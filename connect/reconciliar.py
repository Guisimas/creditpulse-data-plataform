"""Reconciliação tópicos × banco.

Uso:
    python -m connect.reconciliar [--retrato] [--saida ARQUIVO] [--espera-simulador-s 30]

Modo estado (padrão):
1. Estabiliza: confere que o simulador está parado (as maiores chaves de `core.proposta` e
   `core.pagamento` e o último dia fechado não mudam em `--espera-simulador-s`), lê
   `pg_current_wal_lsn()` e espera o `confirmed_flush_lsn` do slot passar dele.
2. Lê cada `cdc.core.*` do início até o fim e reconstrói o último estado de cada chave.
3. Compara contagem e soma exata das colunas monetárias com o banco.

Modo `--retrato`: conta as mensagens `op=r` por tópico contra `count(*)` por tabela.

Relatório JSON em `stdout` (valores monetários em texto decimal). Saída: 0 só com diferença zero
em todas as tabelas; 1 com diferença; 2 com pré-condição não atendida.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import uuid
from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import Any

import psycopg

from connect.log_json import Log
from connect.slot import SLOT

log = Log("connect")


@dataclass(frozen=True)
class Tabela:
    chave: str
    colunas: tuple[str, ...]


# As tabelas do `monitoramento` ficam de fora.
TABELAS: dict[str, Tabela] = {
    "cliente": Tabela("cliente_id", ("renda_mensal",)),
    "proposta": Tabela("proposta_id", ("valor_solicitado",)),
    "contrato": Tabela("contrato_id", ("valor_principal", "saldo_devedor")),
    "parcela": Tabela("parcela_id", ("valor_parcela", "valor_pago")),
    "pagamento": Tabela("pagamento_id", ("valor",)),
    "calendario_operacional": Tabela("data_referencia", ()),
}


def topico(tabela: str) -> str:
    return f"cdc.core.{tabela}"


@dataclass(frozen=True)
class Evento:
    """Uma mensagem de captura já decodificada. `op=None` é a marca de remoção (valor nulo)."""

    tabela: str
    chave: Any
    op: str | None
    lsn: int | None
    valores: dict[str, Any] | None


# ------------------------------------------------------------------ estado e contagens


@dataclass
class EstadoTabela:
    tabela: str
    linhas: dict[Any, tuple[Decimal, ...]] = field(default_factory=dict)
    repetidos: int = 0
    _vistos: set[tuple[Any, str, int | None]] = field(default_factory=set)
    _retrato: set[Any] = field(default_factory=set)

    def aplicar(self, evento: Evento) -> None:
        if evento.op is None:  # marca de remoção
            self.linhas.pop(evento.chave, None)
            return
        # Repetidos são contados, mas aplicados mesmo assim: a última mensagem de cada chave
        # vale. Um retrato refeito depois de uma queda traz valores mais novos para as mesmas
        # chaves, e uma retomada reenvia os eventos em ordem até o fim.
        if evento.op == "r":
            if evento.chave in self._retrato:
                self.repetidos += 1
            self._retrato.add(evento.chave)
        else:
            identidade = (evento.chave, evento.op, evento.lsn)
            if identidade in self._vistos:
                self.repetidos += 1
            self._vistos.add(identidade)
        if evento.op == "d":
            self.linhas.pop(evento.chave, None)
            return
        if evento.valores is None:
            raise ValueError(f"evento {evento.op} sem `after` em {self.tabela}")
        colunas = TABELAS[self.tabela].colunas
        self.linhas[evento.chave] = tuple(
            Decimal(evento.valores[c]) if evento.valores.get(c) is not None else Decimal(0)
            for c in colunas
        )

    def contagem(self) -> int:
        return len(self.linhas)

    def somas(self) -> dict[str, Decimal]:
        colunas = TABELAS[self.tabela].colunas
        totais = [Decimal(0)] * len(colunas)
        for valores in self.linhas.values():
            for i, valor in enumerate(valores):
                totais[i] += valor
        return dict(zip(colunas, totais, strict=True))


@dataclass
class ContagemRetrato:
    linhas: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    repetidos: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    _chaves: dict[str, set[Any]] = field(default_factory=lambda: defaultdict(set))

    def aplicar(self, evento: Evento) -> None:
        if evento.op != "r":
            return
        if evento.chave in self._chaves[evento.tabela]:
            self.repetidos[evento.tabela] += 1
            return
        self._chaves[evento.tabela].add(evento.chave)
        self.linhas[evento.tabela] += 1


def relatorio_retrato(contagem: ContagemRetrato, banco: dict[str, int]) -> dict[str, Any]:
    tabelas = []
    for nome in TABELAS:
        linhas_topico = contagem.linhas.get(nome, 0)
        tabelas.append({
            "tabela": nome,
            "linhas_banco": banco[nome],
            "linhas_topico": linhas_topico,
            "repetidos": contagem.repetidos.get(nome, 0),
            "ok": linhas_topico == banco[nome],
        })
    return {"modo": "retrato", "tabelas": tabelas, "ok": all(t["ok"] for t in tabelas)}


def comparar(
    estado: dict[str, EstadoTabela], banco: dict[str, dict[str, Any]], lsn_estavel: str | None
) -> dict[str, Any]:
    tabelas = []
    for nome in TABELAS:
        e = estado[nome]
        b = banco[nome]
        somas_topico = e.somas()
        somas = {
            c: {"banco": str(b["somas"][c]), "topico": str(somas_topico[c])}
            for c in TABELAS[nome].colunas
        }
        ok = e.contagem() == b["linhas"] and all(
            Decimal(v["banco"]) == Decimal(v["topico"]) for v in somas.values()
        )
        tabelas.append({
            "tabela": nome,
            "linhas_banco": b["linhas"],
            "linhas_topico": e.contagem(),
            "somas": somas,
            "repetidos": e.repetidos,
            "ok": ok,
        })
    return {
        "modo": "estado",
        "lsn_estavel": lsn_estavel,
        "tabelas": tabelas,
        "ok": all(t["ok"] for t in tabelas),
    }


# ------------------------------------------------------------------ leitura dos tópicos


def _chave(bruta: Any) -> Any:
    if isinstance(bruta, dict):
        valores = tuple(bruta.values())
        return valores[0] if len(valores) == 1 else valores
    return bruta


def ler_topicos(
    topicos: Iterable[str],
    bootstrap: str | None = None,
    registro: str | None = None,
    timeout_s: float = 600,
) -> Iterator[tuple[str, Any, dict[str, Any] | None]]:
    """Lê cada tópico do início até o fim (offsets no momento da chamada).

    Gera `(tópico, chave decodificada, valor decodificado ou None)`, na ordem de cada partição.

    O fim vem do aviso do broker, e não do offset do último registro: num tópico gravado em
    transação, o último offset é um marcador, que nunca é entregue.
    """
    from confluent_kafka import (
        OFFSET_BEGINNING,
        DeserializingConsumer,
        KafkaError,
        TopicPartition,
    )
    from confluent_kafka.error import ConsumeError
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from confluent_kafka.schema_registry.avro import AvroDeserializer

    bootstrap = bootstrap or os.environ.get("KAFKA_BOOTSTRAP", "127.0.0.1:19092")
    registro = registro or os.environ.get("CONTRATOS_REGISTRO", "http://127.0.0.1:18081")
    cliente = SchemaRegistryClient({"url": registro})
    consumidor = DeserializingConsumer({
        "bootstrap.servers": bootstrap,
        "group.id": f"reconciliar-{uuid.uuid4()}",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "enable.partition.eof": True,
        "key.deserializer": AvroDeserializer(cliente),
        "value.deserializer": AvroDeserializer(cliente),
    })
    try:
        metadados = consumidor.list_topics(timeout=15).topics
        particoes: list[TopicPartition] = []
        fim: dict[tuple[str, int], int] = {}
        for nome in topicos:
            if nome not in metadados:
                raise RuntimeError(f"tópico {nome} não existe: rode `make cdc-up`")
            for p in metadados[nome].partitions:
                _, alto = consumidor.get_watermark_offsets(TopicPartition(nome, p), timeout=15)
                if alto > 0:
                    fim[(nome, p)] = alto
                    particoes.append(TopicPartition(nome, p, OFFSET_BEGINNING))
        if not particoes:
            return
        consumidor.assign(particoes)
        pendentes = set(fim)
        limite = time.monotonic() + timeout_s
        while pendentes:
            if time.monotonic() > limite:
                raise TimeoutError(f"leitura não chegou ao fim em {timeout_s:.0f} s: {pendentes}")
            try:
                msg = consumidor.poll(1.0)
            except ConsumeError as erro:
                aviso = erro.kafka_message
                if erro.code != KafkaError._PARTITION_EOF or aviso is None:
                    raise RuntimeError(str(erro)) from erro
                alvo = (aviso.topic(), aviso.partition())
                if aviso.offset() >= fim.get(alvo, 0):
                    pendentes.discard(alvo)
                continue
            if msg is None:
                continue
            alvo = (msg.topic(), msg.partition())
            if alvo not in pendentes:
                continue
            yield msg.topic(), msg.key(), msg.value()
            if msg.offset() + 1 >= fim[alvo]:
                pendentes.discard(alvo)
    finally:
        consumidor.close()


def evento_de(nome_topico: str, chave: Any, valor: dict[str, Any] | None) -> Evento:
    tabela = nome_topico.rsplit(".", 1)[-1]
    if valor is None:
        return Evento(tabela, _chave(chave), None, None, None)
    linha = valor.get("after") if valor.get("op") != "d" else valor.get("before")
    return Evento(
        tabela=tabela,
        chave=_chave(chave),
        op=valor.get("op"),
        lsn=(valor.get("source") or {}).get("lsn"),
        valores=linha,
    )


# ------------------------------------------------------------------ banco


def contar_banco(dsn: str) -> dict[str, int]:
    with psycopg.connect(dsn, autocommit=True) as conn:
        return {
            nome: conn.execute(f"SELECT count(*) FROM core.{nome}").fetchone()[0]
            for nome in TABELAS
        }


def somar_banco(dsn: str) -> dict[str, dict[str, Any]]:
    resultado: dict[str, dict[str, Any]] = {}
    with psycopg.connect(dsn) as conn, conn.transaction():
        # Uma transação de leitura repetível: todas as tabelas no mesmo instante.
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        for nome, t in TABELAS.items():
            somas = ", ".join(f"COALESCE(sum({c}), 0)" for c in t.colunas)
            consulta = f"SELECT count(*){', ' + somas if somas else ''} FROM core.{nome}"
            linha = conn.execute(consulta).fetchone()
            resultado[nome] = {
                "linhas": linha[0],
                "somas": {c: Decimal(linha[i + 1]) for i, c in enumerate(t.colunas)},
            }
    return resultado


def marco_simulador(dsn: str) -> tuple[Any, ...]:
    with psycopg.connect(dsn, autocommit=True) as conn:
        return conn.execute(
            "SELECT (SELECT max(proposta_id) FROM core.proposta),"
            "       (SELECT max(pagamento_id) FROM core.pagamento),"
            "       (SELECT max(data_referencia) FROM core.calendario_operacional)"
        ).fetchone()


class SimuladorLigado(RuntimeError):
    pass


def conferir_simulador_parado(
    dsn: str, espera_s: float, dormir: Callable[[float], None] = time.sleep
) -> None:
    antes = marco_simulador(dsn)
    dormir(espera_s)
    if marco_simulador(dsn) != antes:
        raise SimuladorLigado(
            "o banco mudou durante a espera: pare o simulador antes de reconciliar"
        )


def esperar_slot_alcancar(dsn: str, timeout_s: float = 120, slot: str = SLOT) -> str:
    """Espera o slot confirmar todo o WAL gerado até agora; devolve o LSN de referência."""
    with psycopg.connect(dsn, autocommit=True) as conn:
        (alvo,) = conn.execute("SELECT pg_current_wal_lsn()::text").fetchone()
        limite = time.monotonic() + timeout_s
        while True:
            linha = conn.execute(
                "SELECT pg_wal_lsn_diff(confirmed_flush_lsn, %s::pg_lsn) >= 0 "
                "FROM pg_replication_slots WHERE slot_name = %s",
                (alvo, slot),
            ).fetchone()
            if linha is None:
                raise RuntimeError(f"slot {slot} não existe: rode `make cdc-up`")
            if linha[0]:
                return alvo
            if time.monotonic() > limite:
                raise TimeoutError(f"o slot não confirmou {alvo} em {timeout_s:.0f} s")
            time.sleep(2)


# ------------------------------------------------------------------ execução


def reconciliar_estado(
    dsn: str,
    bootstrap: str | None = None,
    registro: str | None = None,
    espera_simulador_s: float = 30,
) -> dict[str, Any]:
    conferir_simulador_parado(dsn, espera_simulador_s)
    lsn = esperar_slot_alcancar(dsn)
    estado = {nome: EstadoTabela(nome) for nome in TABELAS}
    for nome_topico, chave, valor in ler_topicos(map(topico, TABELAS), bootstrap, registro):
        evento = evento_de(nome_topico, chave, valor)
        estado[evento.tabela].aplicar(evento)
    return comparar(estado, somar_banco(dsn), lsn)


def reconciliar_retrato(
    dsn: str, bootstrap: str | None = None, registro: str | None = None
) -> dict[str, Any]:
    contagem = ContagemRetrato()
    for nome_topico, chave, valor in ler_topicos(map(topico, TABELAS), bootstrap, registro):
        contagem.aplicar(evento_de(nome_topico, chave, valor))
    return relatorio_retrato(contagem, contar_banco(dsn))


def main(argv: list[str] | None = None) -> int:
    from db.conexao import PreCondicao, dsn_debezium

    parser = argparse.ArgumentParser(prog="python -m connect.reconciliar")
    parser.add_argument("--retrato", action="store_true")
    parser.add_argument("--saida", type=Path)
    parser.add_argument("--espera-simulador-s", type=float, default=30)
    args = parser.parse_args(argv)
    inicio = time.monotonic()
    try:
        dsn = dsn_debezium()
        if args.retrato:
            relatorio = reconciliar_retrato(dsn)
        else:
            relatorio = reconciliar_estado(dsn, espera_simulador_s=args.espera_simulador_s)
    except (PreCondicao, SimuladorLigado) as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    except Exception as erro:
        log.erro("reconciliacao_falhou", f"{type(erro).__name__}: {erro}")
        return 1
    texto = json.dumps(relatorio, indent=2, ensure_ascii=False)
    print(texto)
    if args.saida:
        args.saida.parent.mkdir(parents=True, exist_ok=True)
        args.saida.write_text(texto + "\n", encoding="utf-8")
    log.info(
        "reconciliacao_concluida",
        # Chave de rastreio da captura (Constitution VI): até a fase 3 não há `evento_id`; o
        # estado reconciliado vale até esta posição no log do banco.
        lsn_estavel=relatorio.get("lsn_estavel"),
        modo=relatorio["modo"],
        ok=relatorio["ok"],
        tabelas_com_diferenca=[t["tabela"] for t in relatorio["tabelas"] if not t["ok"]],
        repetidos_total=sum(t["repetidos"] for t in relatorio["tabelas"]),
        duracao_s=round(time.monotonic() - inicio, 1),
    )
    return 0 if relatorio["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
