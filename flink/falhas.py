"""Injetor de falhas, conferência da DLQ e reprocessamento.

Uso:
    python -m flink.falhas injetar [--casos DQ-01,DQ-04] [--execucao-id ID]
    python -m flink.falhas injetar --taxa-pct 2 --duracao-min 6
    python -m flink.falhas conferir [--execucao-id ID] [--esperar-min 6] [--saida ARQ]
    python -m flink.falhas reprocessar (--regra DQ-06 | --offsets 10,11) [--correcao ARQ.toml]
                                       [--confirmar]

- `injetar` publica os casos de `flink/falhas/catalogo.toml` direto nos tópicos `cdc.core.*`, cada
  um com o cabeçalho `creditpulse.injecao=<execucao_id>:<caso>`.
  Com `--taxa-pct`, repete um caso sem parar por `--duracao-min`, até ele ser essa parte dos
  eventos lidos: é como se provoca o alerta de DLQ, com a fonte gravando.
- `conferir` lê as DLQs e confere, caso a caso, o tópico e a regra (`dlq.regra`). O caso `DOMINIO`
  só é conferido com `teste_dominio.ativo = true`; senão sai como `pulado`.
- `reprocessar` lista (sem `--confirmar`) ou reenvia ao tópico de origem as mensagens da
  `dlq.cdc` escolhidas, com `creditpulse.reprocessado=<offset na DLQ>`, aplicando a correção do
  arquivo (`[colunas]`) quando houver. O serving é idempotente: reenviar duas vezes não duplica.

Saída: 0 sucesso, 1 caso faltando ou divergente, 2 pré-condição.
"""

from __future__ import annotations

import argparse
import io
import json
import math
import random
import sys
import time
import tomllib
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any, Protocol

from flink.log_json import Log

RAIZ = Path(__file__).resolve().parent
CATALOGO = RAIZ / "falhas" / "catalogo.toml"
EVIDENCIA = RAIZ.parent / "docs" / "evidencias" / "fase-3" / "dlq-injecao.json"
CABECALHO_INJECAO = "creditpulse.injecao"
CABECALHO_REPROCESSADO = "creditpulse.reprocessado"
DLQ_CDC = "dlq.cdc"
PREFIXO_CDC = "cdc.core."
# Reprovado sem estado e sem banco, com chave negativa: repetir não muda nada no serving.
CASO_EM_VOLUME = "DQ-02-pagamento-valor-negativo"
DLQ_DOMINIO = "dlq.dominio"
SCHEMA_INEXISTENTE = 2**31 - 1

log = Log("flink")


class PreCondicao(RuntimeError):
    pass


# ------------------------------------------------------------------ portas (Kafka, registro, banco)


@dataclass
class Mensagem:
    topico: str
    particao: int
    offset: int
    chave: bytes | None
    valor: bytes | None
    cabecalhos: dict[str, str] = field(default_factory=dict)
    timestamp_ms: int = 0


class Kafka(Protocol):
    def produzir(self, topico: str, chave: bytes | None, valor: bytes | None,
                 cabecalhos: dict[str, str]) -> None: ...

    def ler(self, topico: str) -> list[Mensagem]: ...

    def fim(self, prefixo: str) -> int: ...

    def confirmar(self) -> None: ...


class Registro(Protocol):
    def ultimo(self, subject: str) -> tuple[int, dict[str, Any]]: ...

    def por_id(self, schema_id: int) -> dict[str, Any]: ...


class Banco(Protocol):
    def contrato_real(self) -> dict[str, Any]: ...

    def parcela_real(self) -> dict[str, Any]: ...


# ------------------------------------------------------------------ catálogo


@dataclass
class Caso:
    id: str
    regra: str
    dlq: str
    tipo: str
    tabela: str | None = None
    valores: dict[str, Any] = field(default_factory=dict)
    ajuste: str | None = None


@dataclass
class Catalogo:
    casos: list[Caso]
    bases: dict[str, dict[str, Any]]

    def escolher(self, ids: Iterable[str] | None) -> list[Caso]:
        if not ids:
            return list(self.casos)
        pedidos = list(ids)
        escolhidos = [c for c in self.casos
                      if any(c.id == p or c.regra == p for p in pedidos)]
        desconhecidos = [p for p in pedidos
                         if not any(c.id == p or c.regra == p for c in self.casos)]
        if desconhecidos:
            raise PreCondicao(f"casos desconhecidos: {', '.join(desconhecidos)}")
        return escolhidos


def carregar_catalogo(caminho: Path = CATALOGO) -> Catalogo:
    dados = tomllib.loads(caminho.read_text(encoding="utf-8"))
    casos = [Caso(**c) for c in dados.get("caso", [])]
    return Catalogo(casos, dados.get("base", {}))


# ------------------------------------------------------------------ Avro com o schema registrado


def _decimal_escala(tipo: dict[str, Any]) -> int:
    if "scale" in tipo:
        return int(tipo["scale"])
    return int(tipo.get("connect.parameters", {}).get("scale", 0))


def _converter(tipo: Any, valor: Any, nomeados: dict[str, Any]) -> Any:
    """Valor Python natural (texto de dinheiro, data ISO) → valor que o fastavro escreve."""
    if isinstance(tipo, list):
        if valor is None:
            return None
        ramo = next(t for t in tipo if t != "null")
        return _converter(ramo, valor, nomeados)
    if isinstance(tipo, str) and tipo in nomeados:
        return _converter(nomeados[tipo], valor, nomeados)
    if isinstance(tipo, dict):
        if tipo.get("logicalType") == "decimal":
            return Decimal(str(valor)).quantize(Decimal(1).scaleb(-_decimal_escala(tipo)))
        if tipo.get("connect.name") == "io.debezium.time.Date":
            if isinstance(valor, str):
                valor = date.fromisoformat(valor)
            return valor.toordinal() - date(1970, 1, 1).toordinal() if isinstance(valor, date) \
                else int(valor)
        if tipo.get("type") == "record":
            return {f["name"]: _converter(f["type"], valor.get(f["name"]), nomeados)
                    for f in tipo["fields"] if f["name"] in valor}
        return _converter(tipo["type"], valor, nomeados)
    if tipo in ("int", "long"):
        return int(valor)
    if tipo == "string":
        return str(valor)
    return valor


def _nomeados(schema: Any, saida: dict[str, Any] | None = None, ns: str = "") -> dict[str, Any]:
    """Tipos nomeados do schema (o `after` do Debezium referencia o `Value` do `before`)."""
    saida = {} if saida is None else saida
    if isinstance(schema, list):
        for s in schema:
            _nomeados(s, saida, ns)
    elif isinstance(schema, dict):
        espaco = schema.get("namespace", ns)
        if schema.get("type") == "record":
            saida[schema["name"]] = schema
            saida[f"{espaco}.{schema['name']}" if espaco else schema["name"]] = schema
            for f in schema["fields"]:
                _nomeados(f["type"], saida, espaco)
        elif isinstance(schema.get("type"), dict | list):
            _nomeados(schema["type"], saida, espaco)
    return saida


def tipo_da_linha(envelope: dict[str, Any]) -> dict[str, Any]:
    antes = next(f for f in envelope["fields"] if f["name"] == "before")["type"]
    return next(t for t in antes if isinstance(t, dict))


def codificar(schema_id: int, schema: dict[str, Any], valor: dict[str, Any]) -> bytes:
    import fastavro

    saida = io.BytesIO()
    saida.write(b"\x00" + schema_id.to_bytes(4, "big"))
    fastavro.schemaless_writer(saida, fastavro.parse_schema(schema), valor)
    return saida.getvalue()


def decodificar(dados: bytes, registro: Registro) -> tuple[int, dict[str, Any], dict[str, Any]]:
    import fastavro

    if len(dados) < 5 or dados[0] != 0:
        raise ValueError("mensagem sem o byte mágico do registro")
    schema_id = int.from_bytes(dados[1:5], "big")
    schema = registro.por_id(schema_id)
    valor = fastavro.schemaless_reader(io.BytesIO(dados[5:]), fastavro.parse_schema(schema), None)
    return schema_id, schema, valor


def _envelope(tabela: str, linha: dict[str, Any], envelope: dict[str, Any], agora_ms: int) -> dict:
    nomeados = _nomeados(envelope)
    return {
        "before": None,
        "after": _converter(tipo_da_linha(envelope), linha, nomeados),
        "source": {"version": "2.7", "connector": "postgresql", "name": "cdc", "ts_ms": agora_ms,
                   "db": "oltp", "schema": "core", "table": tabela},
        "op": "c",
        "ts_ms": agora_ms,
    }


def linha_do_caso(caso: Caso, catalogo: Catalogo, banco: Banco | None) -> dict[str, Any]:
    linha = {**catalogo.bases[caso.tabela], **caso.valores}
    if caso.ajuste == "vencimento_antes_da_contratacao":
        contrato = _exigir(banco).contrato_real()
        linha["contrato_id"] = contrato["contrato_id"]
        linha["data_vencimento"] = contrato["data_contratacao"] - timedelta(days=1)
    elif caso.ajuste == "pagamento_maior_que_parcela":
        parcela = _exigir(banco).parcela_real()
        linha["parcela_id"] = parcela["parcela_id"]
        linha["valor"] = str(Decimal(parcela["valor_parcela"]) + Decimal("0.01"))
    elif caso.ajuste:
        raise PreCondicao(f"ajuste desconhecido no catálogo: {caso.ajuste}")
    return linha


def _exigir(banco: Banco | None) -> Banco:
    if banco is None:
        raise PreCondicao("DQ-04 e DQ-05 precisam do banco (PG_DEBEZIUM_SENHA no .env)")
    return banco


# ------------------------------------------------------------------ injetar


def novo_execucao_id(agora: datetime | None = None) -> str:
    return "inj-" + (agora or datetime.now(UTC)).strftime("%Y%m%dT%H%M%SZ")


def inicio_da_execucao(execucao_id: str) -> datetime | None:
    try:
        return datetime.strptime(execucao_id.removeprefix("inj-"), "%Y%m%dT%H%M%SZ").replace(
            tzinfo=UTC)
    except ValueError:
        return None


def mensagem_do_caso(caso: Caso, catalogo: Catalogo, registro: Registro, banco: Banco | None,
                     agora_ms: int, sorteio: random.Random) -> tuple[str, bytes | None, bytes]:
    topico = f"cdc.core.{caso.tabela}"
    id_valor, envelope = registro.ultimo(f"{topico}-value")
    id_chave, schema_chave = registro.ultimo(f"{topico}-key")
    linha = linha_do_caso(caso, catalogo, banco)
    chave = codificar(id_chave, schema_chave,
                      {f["name"]: int(linha[f["name"]]) for f in schema_chave["fields"]})
    valido = codificar(id_valor, envelope, _envelope(caso.tabela, linha, envelope, agora_ms))
    if caso.tipo == "avro":
        return topico, chave, valido
    if caso.tipo == "bytes_aleatorios":
        return topico, chave, bytes(sorteio.getrandbits(8) for _ in range(64))
    if caso.tipo == "magico_errado":
        return topico, chave, b"\x01" + valido[1:]
    if caso.tipo == "schema_inexistente":
        return topico, chave, b"\x00" + SCHEMA_INEXISTENTE.to_bytes(4, "big") + valido[5:]
    raise PreCondicao(f"tipo desconhecido no catálogo: {caso.tipo}")


def injetar(kafka: Kafka, registro: Registro, banco: Banco | None, catalogo: Catalogo,
            casos: Iterable[str] | None = None, execucao_id: str | None = None,
            agora: Callable[[], datetime] = lambda: datetime.now(UTC)) -> dict[str, Any]:
    momento = agora()
    execucao_id = execucao_id or novo_execucao_id(momento)
    sorteio = random.Random(execucao_id)
    agora_ms = int(momento.timestamp() * 1000)
    injetados, pulados = [], []
    for caso in catalogo.escolher(casos):
        if caso.tipo == "dominio":
            pulados.append(caso.id)
            continue
        topico, chave, valor = mensagem_do_caso(caso, catalogo, registro, banco, agora_ms, sorteio)
        kafka.produzir(topico, chave, valor, {CABECALHO_INJECAO: f"{execucao_id}:{caso.id}"})
        injetados.append(caso.id)
        log.info("falha_injetada", execucao_id=execucao_id, caso=caso.id, topico=topico)
    return {"execucao_id": execucao_id, "injetados": injetados, "gerados_pelo_job": pulados}


def quantas_injetar(da_fonte: int, taxa_pct: float) -> int:
    """Quantas falhas somar a `da_fonte` eventos para elas serem `taxa_pct` do total."""
    parte = taxa_pct / 100
    return math.ceil(da_fonte * parte / (1 - parte))


def injetar_em_volume(kafka: Kafka, registro: Registro, catalogo: Catalogo, taxa_pct: float,
                      duracao_s: float, passo_s: float = 10, medida_s: float = 60,
                      relogio: Callable[[], float] = time.monotonic,
                      dormir: Callable[[float], None] = time.sleep,
                      agora: Callable[[], datetime] = lambda: datetime.now(UTC),
                      ) -> dict[str, Any]:
    """Acompanha o que a fonte grava e injeta na mesma proporção durante `duracao_s`.

    A quantidade segue o tráfego de cada passo, e não uma taxa fixa, porque ele vem em rajadas: o
    fechamento de um dia simulado grava milhares de eventos em poucos segundos.
    """
    if not 0 < taxa_pct < 100 or duracao_s <= 0:
        raise PreCondicao("a taxa vai de 0 a 100 (sem os extremos) e a duração é maior que zero")
    momento = agora()
    execucao_id = novo_execucao_id(momento)
    caso = next(c for c in catalogo.casos if c.id == CASO_EM_VOLUME)
    antes = kafka.fim(PREFIXO_CDC)
    dormir(medida_s)
    ultimo = kafka.fim(PREFIXO_CDC)
    if ultimo == antes:
        raise PreCondicao(f"nenhum evento da fonte em {medida_s:.0f} s: ligue o simulador")
    por_segundo = (ultimo - antes) / medida_s
    log.info("injecao_iniciada", execucao_id=execucao_id, eventos_por_segundo=round(por_segundo, 1),
             taxa_pct=taxa_pct, duracao_s=duracao_s)
    topico, chave, valor = mensagem_do_caso(caso, catalogo, registro, None,
                                            int(momento.timestamp() * 1000),
                                            random.Random(execucao_id))
    cabecalhos = {CABECALHO_INJECAO: f"{execucao_id}:{caso.id}"}
    inicio = relogio()
    da_fonte = injetados = 0
    while relogio() - inicio < duracao_s:
        dormir(passo_s)
        fim = kafka.fim(PREFIXO_CDC)
        novos = fim - ultimo
        lote = quantas_injetar(novos, taxa_pct)
        for _ in range(lote):
            kafka.produzir(topico, chave, valor, cabecalhos)
        kafka.confirmar()
        da_fonte += novos
        injetados += lote
        ultimo = fim + lote
    return {"execucao_id": execucao_id, "caso": caso.id, "inicio": momento.isoformat(),
            "duracao_s": round(relogio() - inicio, 1), "eventos_por_segundo": round(por_segundo, 1),
            "da_fonte": da_fonte, "injetados": injetados, "taxa_pedida_pct": taxa_pct,
            "taxa_obtida_pct": round(100 * injetados / max(da_fonte + injetados, 1), 2)}


# ------------------------------------------------------------------ conferir


def _encontrados(kafka: Kafka, execucao_id: str) -> dict[str, tuple[str, str]]:
    achados: dict[str, tuple[str, str]] = {}
    prefixo = f"{execucao_id}:"
    for topico in (DLQ_CDC, DLQ_DOMINIO):
        for m in kafka.ler(topico):
            marca = m.cabecalhos.get(CABECALHO_INJECAO, "")
            if marca.startswith(prefixo):
                achados[marca[len(prefixo):]] = (topico, m.cabecalhos.get("dlq.regra", ""))
    return achados


def _dominio_encontrado(kafka: Kafka, desde: datetime | None) -> bool:
    limite = 0 if desde is None else int(desde.timestamp() * 1000)
    return any(m.cabecalhos.get("dlq.regra") == "DOMINIO" and m.timestamp_ms >= limite
               for m in kafka.ler(DLQ_DOMINIO))


def avaliar(catalogo: Catalogo, casos: list[Caso], achados: dict[str, tuple[str, str]],
            dominio_ativo: bool, dominio_achado: bool) -> list[dict[str, Any]]:
    linhas = []
    for caso in casos:
        linha: dict[str, Any] = {"caso": caso.id, "regra_esperada": caso.regra,
                                 "dlq_esperada": caso.dlq}
        if caso.tipo == "dominio":
            if not dominio_ativo:
                linha.update(status="pulado", ok=None,
                             motivo="teste_dominio.ativo = false em flink/config/regras.toml")
            else:
                linha.update(dlq_encontrada=DLQ_DOMINIO if dominio_achado else None,
                             regra_encontrada="DOMINIO" if dominio_achado else None,
                             status="ok" if dominio_achado else "faltando", ok=dominio_achado)
        else:
            topico, regra = achados.get(caso.id, (None, None))
            ok = topico == caso.dlq and regra == caso.regra
            linha.update(dlq_encontrada=topico, regra_encontrada=regra, ok=ok,
                         status="ok" if ok else ("faltando" if topico is None else "divergente"))
        linhas.append(linha)
    return linhas


def conferir(kafka: Kafka, catalogo: Catalogo, execucao_id: str, dominio_ativo: bool,
             casos: Iterable[str] | None = None, esperar_s: float = 360, passo_s: float = 15,
             relogio: Callable[[], float] = time.monotonic,
             dormir: Callable[[float], None] = time.sleep) -> dict[str, Any]:
    escolhidos = catalogo.escolher(casos)
    limite = relogio() + esperar_s
    while True:
        linhas = avaliar(catalogo, escolhidos, _encontrados(kafka, execucao_id), dominio_ativo,
                         _dominio_encontrado(kafka, inicio_da_execucao(execucao_id)))
        pendentes = [linha for linha in linhas if linha["ok"] is False]
        if not pendentes or relogio() >= limite:
            break
        dormir(passo_s)
    for linha in linhas:
        if linha["ok"] is False:
            log.aviso("caso_divergente", **{k: v for k, v in linha.items() if k != "ok"})
    return {
        "execucao_id": execucao_id,
        "momento": datetime.now(UTC).isoformat(timespec="seconds"),
        "casos": linhas,
        "ok": all(linha["ok"] is not False for linha in linhas),
    }


# ------------------------------------------------------------------ reprocessar


def aplicar_correcao(valor: bytes, correcao: dict[str, Any], registro: Registro) -> bytes:
    schema_id, schema, envelope = decodificar(valor, registro)
    nomeados = _nomeados(schema)
    tipos = {f["name"]: f["type"] for f in tipo_da_linha(schema)["fields"]}
    linha = dict(envelope["after"])
    for coluna, novo in correcao.items():
        if coluna not in tipos:
            raise PreCondicao(f"coluna {coluna} não existe na tabela da mensagem")
        linha[coluna] = _converter(tipos[coluna], novo, nomeados)
    envelope["after"] = linha
    return codificar(schema_id, schema, envelope)


def reprocessar(kafka: Kafka, registro: Registro, regra: str | None = None,
                offsets: Iterable[int] | None = None, correcao: dict[str, Any] | None = None,
                confirmar: bool = False) -> list[dict[str, Any]]:
    if not regra and not offsets:
        raise PreCondicao("informe --regra ou --offsets")
    alvo = set(offsets or [])
    escolhidas = [m for m in kafka.ler(DLQ_CDC)
                  if (regra and m.cabecalhos.get("dlq.regra") == regra)
                  or (alvo and m.offset in alvo)]
    saida = []
    for m in escolhidas:
        origem = m.cabecalhos.get("dlq.topico")
        item = {"offset": m.offset, "topico": origem, "regra": m.cabecalhos.get("dlq.regra"),
                "correcao": bool(correcao), "acao": "listado"}
        if confirmar:
            if not origem or not origem.startswith("cdc.core."):
                item["acao"] = "ignorado: sem tópico de origem válido"
            else:
                valor = aplicar_correcao(m.valor, correcao, registro) if correcao else m.valor
                kafka.produzir(origem, m.chave, valor, {CABECALHO_REPROCESSADO: str(m.offset)})
                item["acao"] = "reenviado"
                log.info("mensagem_reprocessada", offset_dlq=m.offset, topico=origem,
                         regra=item["regra"])
        saida.append(item)
    return saida


# ------------------------------------------------------------------ adaptadores reais


class KafkaReal:
    def __init__(self, bootstrap: str) -> None:
        from confluent_kafka import Producer

        self.bootstrap = bootstrap
        self.produtor = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True})

    def produzir(self, topico, chave, valor, cabecalhos) -> None:
        self.produtor.produce(topico, key=chave, value=valor,
                              headers=[(k, v.encode()) for k, v in cabecalhos.items()])
        self.produtor.poll(0)

    def fim(self, prefixo: str) -> int:
        """Soma dos offsets finais dos tópicos com esse prefixo."""
        from confluent_kafka import Consumer, TopicPartition

        consumidor = Consumer({"bootstrap.servers": self.bootstrap, "group.id": "falhas-fim"})
        try:
            return sum(
                consumidor.get_watermark_offsets(TopicPartition(nome, p), timeout=15)[1]
                for nome, meta in consumidor.list_topics(timeout=15).topics.items()
                if nome.startswith(prefixo) for p in meta.partitions)
        finally:
            consumidor.close()

    def confirmar(self) -> None:
        self.fechar()

    def fechar(self) -> None:
        if self.produtor.flush(30) > 0:
            raise RuntimeError("mensagens não confirmadas pelo Kafka em 30 s")

    def ler(self, topico: str) -> list[Mensagem]:
        import uuid

        from confluent_kafka import OFFSET_BEGINNING, Consumer, TopicPartition

        consumidor = Consumer({"bootstrap.servers": self.bootstrap,
                               "group.id": f"falhas-{uuid.uuid4()}", "enable.auto.commit": False})
        try:
            meta = consumidor.list_topics(topico, timeout=15).topics.get(topico)
            if meta is None or meta.error is not None:
                return []
            fim = {}
            for p in meta.partitions:
                _, alto = consumidor.get_watermark_offsets(TopicPartition(topico, p), timeout=15)
                if alto > 0:
                    fim[p] = alto
            if not fim:
                return []
            consumidor.assign([TopicPartition(topico, p, OFFSET_BEGINNING) for p in fim])
            lidas: list[Mensagem] = []
            limite = time.monotonic() + 120
            while fim and time.monotonic() < limite:
                m = consumidor.poll(1.0)
                if m is None or m.error():
                    continue
                cab = {k: (v or b"").decode("utf-8", "replace") for k, v in (m.headers() or [])}
                lidas.append(Mensagem(m.topic(), m.partition(), m.offset(), m.key(), m.value(),
                                      cab, m.timestamp()[1]))
                if m.offset() + 1 >= fim.get(m.partition(), 0):
                    fim.pop(m.partition(), None)
            return lidas
        finally:
            consumidor.close()


class RegistroReal:
    def __init__(self, url: str) -> None:
        from confluent_kafka.schema_registry import SchemaRegistryClient

        self.cliente = SchemaRegistryClient({"url": url})

    def ultimo(self, subject: str) -> tuple[int, dict[str, Any]]:
        versao = self.cliente.get_latest_version(subject)
        return versao.schema_id, json.loads(versao.schema.schema_str)

    def por_id(self, schema_id: int) -> dict[str, Any]:
        return json.loads(self.cliente.get_schema(schema_id).schema_str)


class BancoReal:
    """Leituras só com o papel `debezium`."""

    def __init__(self, dsn: str) -> None:
        self.dsn = dsn

    def _um(self, consulta: str) -> dict[str, Any]:
        import psycopg
        from psycopg.rows import dict_row

        with psycopg.connect(self.dsn, autocommit=True, row_factory=dict_row) as conn:
            linha = conn.execute(consulta).fetchone()
        if linha is None:
            raise PreCondicao("o banco não tem contrato ativo com parcela: carregue o histórico")
        return linha

    def contrato_real(self) -> dict[str, Any]:
        return self._um("SELECT contrato_id, data_contratacao FROM core.contrato "
                        "WHERE status = 'ativo' ORDER BY contrato_id LIMIT 1")

    def parcela_real(self) -> dict[str, Any]:
        return self._um("SELECT parcela_id, valor_parcela FROM core.parcela "
                        "WHERE status IN ('aberta', 'vencida') ORDER BY parcela_id LIMIT 1")


# ------------------------------------------------------------------ comando


def _gravar(dados: dict[str, Any], saida: Path | None) -> None:
    texto = json.dumps(dados, indent=2, ensure_ascii=False, default=str)
    if saida:
        saida.parent.mkdir(parents=True, exist_ok=True)
        saida.write_text(texto + "\n", encoding="utf-8")
    print(texto)


def main(argv: list[str] | None = None) -> int:
    import os

    from flink.operar import teste_dominio_ativo

    parser = argparse.ArgumentParser(prog="python -m flink.falhas")
    sub = parser.add_subparsers(dest="comando", required=True)
    p_inj = sub.add_parser("injetar")
    p_inj.add_argument("--casos")
    p_inj.add_argument("--execucao-id")
    p_inj.add_argument("--taxa-pct", type=float)
    p_inj.add_argument("--duracao-min", type=float, default=6)
    p_conf = sub.add_parser("conferir")
    p_conf.add_argument("--execucao-id")
    p_conf.add_argument("--casos")
    p_conf.add_argument("--esperar-min", type=float, default=6)
    p_conf.add_argument("--saida", type=Path, default=EVIDENCIA)
    p_rep = sub.add_parser("reprocessar")
    p_rep.add_argument("--regra")
    p_rep.add_argument("--offsets")
    p_rep.add_argument("--correcao", type=Path)
    p_rep.add_argument("--confirmar", action="store_true")
    args = parser.parse_args(argv)

    ultima = RAIZ / ".ultima-injecao"
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "127.0.0.1:19092")
    url = os.environ.get("CONTRATOS_REGISTRO", "http://127.0.0.1:18081")
    catalogo = carregar_catalogo()
    casos = args.casos.split(",") if getattr(args, "casos", None) else None
    try:
        kafka = KafkaReal(bootstrap)
        if args.comando == "injetar" and args.taxa_pct is not None:
            resultado = injetar_em_volume(kafka, RegistroReal(url), catalogo, args.taxa_pct,
                                          args.duracao_min * 60)
            _gravar(resultado, None)
            return 0
        if args.comando == "injetar":
            from db.conexao import dsn_debezium

            precisa_banco = any(c.ajuste for c in catalogo.escolher(casos))
            banco = BancoReal(dsn_debezium()) if precisa_banco else None
            resultado = injetar(kafka, RegistroReal(url), banco, catalogo, casos,
                                args.execucao_id)
            kafka.fechar()
            ultima.write_text(resultado["execucao_id"], encoding="utf-8")
            _gravar(resultado, None)
            return 0
        if args.comando == "conferir":
            execucao_id = args.execucao_id or (
                ultima.read_text(encoding="utf-8").strip() if ultima.exists() else None)
            if not execucao_id:
                raise PreCondicao("nenhuma injeção conhecida: rode `make injetar-falhas` antes")
            relatorio = conferir(kafka, catalogo, execucao_id, teste_dominio_ativo(), casos,
                                 esperar_s=args.esperar_min * 60)
            _gravar(relatorio, args.saida)
            log.info("dlq_conferida", ok=relatorio["ok"], execucao_id=execucao_id)
            return 0 if relatorio["ok"] else 1
        correcao = None
        if args.correcao:
            correcao = tomllib.loads(args.correcao.read_text(encoding="utf-8")).get("colunas", {})
        offsets = [int(o) for o in args.offsets.split(",")] if args.offsets else None
        itens = reprocessar(kafka, RegistroReal(url), args.regra, offsets, correcao,
                            args.confirmar)
        kafka.fechar()
        _gravar({"confirmado": args.confirmar, "mensagens": itens}, None)
        return 0
    except PreCondicao as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    except Exception as erro:
        from db.conexao import PreCondicao as PreCondicaoDb

        if isinstance(erro, PreCondicaoDb):
            log.erro("pre_condicao", str(erro))
            return 2
        raise


if __name__ == "__main__":
    sys.exit(main())
