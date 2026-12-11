"""V3: captura de insert e update do Postgres na nuvem pelo Debezium local (SC-005, FR-011).

Passos: registra o conector, insere e atualiza linhas e mede a latência do commit
(`source.ts_ms`) até a mensagem no tópico; confere o `before` completo no update; pausa o
conector por `--pausa-s` segundos com inserts no intervalo, religa e confere 100% dos eventos;
mede o slot antes, durante e depois. Se o slot reter mais de 1 GiB, o teste para, o slot é
removido e a execução falha com causa `dados`.

Uso: python -m spikes.verificacoes.v3 [--pausa-s 300]
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import sys
import time
import urllib.error
import urllib.request
import uuid
from decimal import Decimal
from typing import Any

from spikes import registro
from spikes.config import SPIKES, V3, agora, iso, nome_evidencia
from spikes.ferramentas import FalhaDeFerramenta, conectar, saida
from spikes.higienizar import mascarar
from spikes.log import Log
from spikes.verificacoes.comum import guardar_evidencia

CONNECT = "http://localhost:8083"
CONECTOR = "spike-cdc"
TOPICO = "spike.spike.teste_cdc"
BOOTSTRAP = "localhost:19092"
SCHEMA_REGISTRY = "http://localhost:18081"
METODO = "debezium-pgoutput"
LIMITE_SLOT = 1024**3
LIMITE_LATENCIA_S = 10.0
INSERTS = 20
UPDATES = 5
INTERVALO_PAUSA_S = 30


class FalhaV3(RuntimeError):
    def __init__(self, mensagem: str, classe: str) -> None:
        super().__init__(mensagem)
        self.classe = classe


def _http(metodo: str, caminho: str, corpo: Any = None) -> Any:
    dados = json.dumps(corpo).encode() if corpo is not None else None
    pedido = urllib.request.Request(
        f"{CONNECT}{caminho}",
        data=dados,
        method=metodo,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(pedido, timeout=30) as resposta:
            texto = resposta.read().decode()
            return json.loads(texto) if texto else None
    except urllib.error.HTTPError as erro:
        raise FalhaV3(
            f"Kafka Connect {metodo} {caminho}: {erro.read().decode()[:800]}", "plataforma"
        ) from erro
    except OSError as erro:
        raise FalhaV3(
            f"Kafka Connect indisponível: rode `make up` ({erro})", "plataforma"
        ) from erro


def registrar_conector() -> None:
    modelo = json.loads((SPIKES / "connect" / "debezium-spike.json").read_text(encoding="utf-8"))
    config = {
        chave: valor.replace("${POSTGRES_HOST}", saida("postgres_host")).replace(
            "${DEBEZIUM_SENHA}", saida("debezium_spike_senha")
        )
        for chave, valor in modelo["config"].items()
    }
    _http("PUT", f"/connectors/{CONECTOR}/config", config)
    _http("PUT", f"/connectors/{CONECTOR}/resume")


def esperar_rodando(timeout_s: int = 120) -> None:
    limite = time.monotonic() + timeout_s
    while time.monotonic() < limite:
        estado = _http("GET", f"/connectors/{CONECTOR}/status")
        tarefas = estado.get("tasks", [])
        falhas = [t for t in tarefas if t.get("state") == "FAILED"]
        if estado["connector"]["state"] == "FAILED" or falhas:
            trace = (falhas[0] if falhas else estado["connector"]).get("trace", "")
            classe = (
                "autorizacao"
                if any(
                    p in trace.lower()
                    for p in (
                        "permission denied",
                        "must be superuser",
                        "replication",
                        "password authentication",
                    )
                )
                else "plataforma"
            )
            raise FalhaV3(f"conector falhou: {trace[:1500]}", classe)
        if (
            estado["connector"]["state"] == "RUNNING"
            and tarefas
            and all(t["state"] == "RUNNING" for t in tarefas)
        ):
            return
        time.sleep(3)
    raise FalhaV3("conector não chegou a RUNNING em 120 s", "plataforma")


def medir_slot(conexao) -> int:
    linha = conexao.execute(
        "SELECT COALESCE(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn), 0)::bigint "
        "FROM pg_replication_slots WHERE slot_name = 'spike_slot'"
    ).fetchone()
    return int(linha[0]) if linha else 0


def remover_slot() -> None:
    """Remove o conector e o slot. No Azure o administrador não tem REPLICATION; o usuário do
    Debezium tem."""
    try:
        _http("DELETE", f"/connectors/{CONECTOR}")
    except FalhaV3:
        pass
    time.sleep(5)
    with conectar("oltp", "debezium_spike", saida("debezium_spike_senha")) as conexao:
        conexao.autocommit = True
        conexao.execute(
            "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
            "WHERE slot_name = 'spike_slot' AND NOT active"
        )


def inserir(conexao, valor: Decimal) -> int:
    return conexao.execute(
        "INSERT INTO spike.teste_cdc (valor, status) VALUES (%s, 'aberta') RETURNING id", (valor,)
    ).fetchone()[0]


def consumidor(pausa_s: int):
    from confluent_kafka import DeserializingConsumer
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from confluent_kafka.schema_registry.avro import AvroDeserializer

    registro_schemas = SchemaRegistryClient({"url": SCHEMA_REGISTRY})
    consumidor_ = DeserializingConsumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"spike-v3-{uuid.uuid4()}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            # O consumidor fica sem `poll` durante a pausa do conector; sem folga, o broker o
            # expulsa do grupo ao passar de 5 min.
            "max.poll.interval.ms": (pausa_s + 300) * 1000,
            "key.deserializer": AvroDeserializer(registro_schemas),
            "value.deserializer": AvroDeserializer(registro_schemas),
        }
    )
    consumidor_.subscribe([TOPICO])
    return consumidor_


def coletar(consumidor_, esperados: set[tuple[int, str]], timeout_s: int) -> dict:
    """Lê o tópico até ver todos os pares (id, op) esperados ou estourar o tempo."""
    vistos: dict[tuple[int, str], dict] = {}
    limite = time.monotonic() + timeout_s
    while time.monotonic() < limite and not esperados <= vistos.keys():
        mensagem = consumidor_.poll(1.0)
        if mensagem is None or mensagem.error() or mensagem.value() is None:
            continue
        valor = mensagem.value()
        linha = valor.get("after") or valor.get("before") or {}
        chave = (int(linha.get("id", -1)), valor.get("op"))
        if chave in esperados:
            vistos[chave] = {
                "op": valor["op"],
                "before": valor.get("before"),
                "after": valor.get("after"),
                "commit_ms": valor["source"]["ts_ms"],
                "topico_ms": mensagem.timestamp()[1],
            }
    return vistos


def p95(valores: list[float]) -> float:
    ordenados = sorted(valores)
    return ordenados[max(0, math.ceil(0.95 * len(ordenados)) - 1)] if ordenados else -1.0


def executar(pausa_s: int, numero: int, log: Log) -> dict:
    medicoes: list[dict] = []
    metricas: dict[str, float] = {}
    with conectar("oltp") as conexao:
        conexao.autocommit = True
        registrar_conector()
        esperar_rodando()
        consumidor_ = consumidor(pausa_s)
        try:
            # Fase 1: inserts e updates com o conector ligado.
            ids = [inserir(conexao, Decimal(f"{100 + i}.25")) for i in range(INSERTS)]
            for id_ in ids[:UPDATES]:
                conexao.execute(
                    "UPDATE spike.teste_cdc SET status = 'paga', "
                    "atualizado_em = now() WHERE id = %s",
                    (id_,),
                )
            esperados = {(i, "c") for i in ids} | {(i, "u") for i in ids[:UPDATES]}
            eventos = coletar(consumidor_, esperados, timeout_s=120)
            latencias = [(e["topico_ms"] - e["commit_ms"]) / 1000 for e in eventos.values()]
            updates = [eventos[(i, "u")] for i in ids[:UPDATES] if (i, "u") in eventos]
            before_ok = sum(
                1
                for e in updates
                if e["before"]
                and e["before"].get("status") == "aberta"
                and e["before"].get("valor") is not None
            )
            amostra = [e for e in (eventos.get((ids[0], "c")), *updates[:1]) if e]
            evidencia_eventos = guardar_evidencia(
                V3, numero, "eventos", json.loads(json.dumps(amostra, default=str))
            )

            # Fase 2: conector parado por `pausa_s`, com inserts no intervalo.
            medicoes.append({"momento": iso(agora()), "fase": "antes", "slot": medir_slot(conexao)})
            _http("PUT", f"/connectors/{CONECTOR}/pause")
            ids_pausa: list[int] = []
            fim_pausa = time.monotonic() + pausa_s
            while time.monotonic() < fim_pausa:
                ids_pausa.append(inserir(conexao, Decimal("77.70")))
                tamanho = medir_slot(conexao)
                medicoes.append({"momento": iso(agora()), "fase": "pausa", "slot": tamanho})
                if tamanho > LIMITE_SLOT:
                    remover_slot()
                    raise FalhaV3(f"slot reteve {tamanho} bytes (> 1 GiB); slot removido", "dados")
                time.sleep(min(INTERVALO_PAUSA_S, max(0.0, fim_pausa - time.monotonic())))
            _http("PUT", f"/connectors/{CONECTOR}/resume")
            esperar_rodando()
            eventos_pausa = coletar(consumidor_, {(i, "c") for i in ids_pausa}, timeout_s=180)
            medicoes.append(
                {"momento": iso(agora()), "fase": "depois", "slot": medir_slot(conexao)}
            )
        finally:
            consumidor_.close()
            # Sem o conector lendo, o slot retém WAL sem limite: sai sempre sem slot.
            try:
                remover_slot()
            except Exception as erro:  # noqa: BLE001
                log.aviso("não consegui remover o slot", detalhe=str(erro)[:300])

    csv_slot = nome_evidencia(V3, numero, "slot", "csv")
    csv_slot.parent.mkdir(parents=True, exist_ok=True)
    with csv_slot.open("w", newline="", encoding="utf-8") as arquivo:
        escritor = csv.DictWriter(arquivo, fieldnames=["momento", "fase", "slot"])
        escritor.writeheader()
        escritor.writerows(medicoes)

    total_esperado = len(esperados) + len(ids_pausa)
    total_recebido = len(eventos) + len(eventos_pausa)
    metricas.update(
        {
            "eventos_esperados": total_esperado,
            "eventos_recebidos": total_recebido,
            "latencia_max_s": round(max(latencias, default=-1.0), 3),
            "latencia_p95_s": round(p95(latencias), 3),
            "updates_com_before_completo": before_ok,
            "slot_antes_bytes": medicoes[0]["slot"],
            "slot_max_pausa_bytes": max((m["slot"] for m in medicoes), default=0),
            "slot_depois_bytes": medicoes[-1]["slot"],
            "pausa_s": pausa_s,
        }
    )
    problemas = []
    if total_recebido < total_esperado:
        problemas.append(f"{total_esperado - total_recebido} evento(s) não chegaram")
    if before_ok < UPDATES:
        problemas.append("update sem `before` completo")
    if metricas["latencia_max_s"] >= LIMITE_LATENCIA_S:
        problemas.append(f"latência máxima {metricas['latencia_max_s']} s (meta < 10 s)")
    return {
        "metricas": metricas,
        "problemas": problemas,
        "evidencias": [evidencia_eventos, f"spikes/evidencias/{csv_slot.name}"],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pausa-s", type=int, default=300)
    args = parser.parse_args(argv)
    numero = registro.proximo_numero(V3)
    log = Log(V3, numero)
    inicio = iso(agora())
    bloco: dict[str, Any] = {"inicio": inicio, "metodo": METODO}
    try:
        resultado = executar(args.pausa_s, numero, log)
        bloco |= {
            "metricas": resultado["metricas"],
            "evidencias": resultado["evidencias"],
            "sucesso": not resultado["problemas"],
        }
        if resultado["problemas"]:
            bloco |= {"erro": "; ".join(resultado["problemas"]), "classe_erro": "dados"}
    except FalhaV3 as erro:
        bloco |= {"sucesso": False, "erro": mascarar(str(erro)), "classe_erro": erro.classe}
    except FalhaDeFerramenta as erro:
        log.erro("erro de configuração", detalhe=mascarar(str(erro)))
        return 2
    except Exception as erro:  # erro do banco ou do Kafka: registrado como falha classificada
        texto = f"{type(erro).__name__}: {erro}"
        classe = (
            "rede"
            if any(p in texto.lower() for p in ("timeout", "timed out", "refused"))
            else "outro"
        )
        bloco |= {"sucesso": False, "erro": mascarar(texto), "classe_erro": classe}
    bloco["fim"] = iso(agora())
    reg = registro.anexar_execucao(V3, bloco)
    log.info(
        "execução registrada",
        sucesso=bloco["sucesso"],
        veredito=reg["veredito"],
        **bloco.get("metricas", {}),
    )
    if not bloco["sucesso"] and bloco.get("classe_erro") == "autorizacao":
        log.aviso(
            "se o Debezium falhou só com privilégio mínimo: make spike-excecao-privilegio "
            "e rode a V3 de novo (FR-011)"
        )
    return 0 if bloco["sucesso"] else 1


if __name__ == "__main__":
    sys.exit(main())
