"""Sonda de latência commit → tópico com um relógio só (FR-028, SC-002; research C5).

Uso: python -m connect.latencia [--duracao-min 30] [--intervalo-s 2] [--saida ARQUIVO]

A cada intervalo, grava uma linha em `monitoramento.sonda_latencia` (papel `simulador`) e anota o
relógio local logo antes do `COMMIT`. Um consumidor no mesmo processo lê
`cdc.monitoramento.sonda_latencia` e anota o relógio local na chegada. A latência medida inclui a
ida ao banco e a leitura do consumidor, então superestima a real.

Relatório JSON em `stdout`; saída 0 só se `ok` (p95 < 1000 ms, ≥ 300 amostras, 0 perdidas).
"""

from __future__ import annotations

import argparse
import json
import math
import os
import sys
import threading
import time
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import psycopg

from connect.log_json import Log

TOPICO = "cdc.monitoramento.sonda_latencia"
META_P95_MS = 1000
MIN_AMOSTRAS = 300

log = Log("connect")


def percentil(valores: list[float], p: float) -> float | None:
    """Percentil nearest-rank (data-model.md, seção 3.2)."""
    if not valores:
        return None
    ordenados = sorted(valores)
    posicao = max(1, math.ceil(p / 100 * len(ordenados)))
    return ordenados[posicao - 1]


@dataclass
class Medicao:
    execucao_id: str
    intervalo_s: float
    prazo_s: float = 30.0
    # marca da amostra → relógio antes do commit / relógio na chegada
    enviadas: dict[Any, float] = field(default_factory=dict)
    recebidas: dict[Any, float] = field(default_factory=dict)
    trava: threading.Lock = field(default_factory=threading.Lock, repr=False)


def relatorio(m: Medicao, inicio: float, fim: float, agora: float) -> dict[str, Any]:
    with m.trava:
        enviadas = dict(m.enviadas)
        recebidas = dict(m.recebidas)
    latencias = [(recebidas[i] - t0) * 1000 for i, t0 in enviadas.items() if i in recebidas]
    sem_chegada = [t0 for i, t0 in enviadas.items() if i not in recebidas]
    perdidas = sum(1 for t0 in sem_chegada if agora - t0 > m.prazo_s)

    def ms(valor: float | None) -> float | None:
        return None if valor is None else round(valor, 1)

    p95 = percentil(latencias, 95)
    return {
        "execucao_id": m.execucao_id,
        "inicio": inicio,
        "fim": fim,
        "duracao_s": round(fim - inicio, 1),
        "intervalo_s": m.intervalo_s,
        "amostras": len(latencias),
        "perdidas": perdidas,
        "pendentes": len(sem_chegada) - perdidas,
        "p50_ms": ms(percentil(latencias, 50)),
        "p95_ms": ms(p95),
        "p99_ms": ms(percentil(latencias, 99)),
        "max_ms": ms(max(latencias) if latencias else None),
        "ok": p95 is not None and p95 < META_P95_MS and len(latencias) >= MIN_AMOSTRAS
        and perdidas == 0,
    }


class Leitor(threading.Thread):
    """Consome o tópico da sonda a partir do fim e anota a chegada de cada `sonda_id`."""

    def __init__(self, medicao: Medicao, bootstrap: str, registro: str) -> None:
        super().__init__(daemon=True)
        self.medicao = medicao
        self.bootstrap = bootstrap
        self.registro = registro
        self.pronto = threading.Event()
        self.parar = threading.Event()
        self.erro: Exception | None = None

    def run(self) -> None:
        from confluent_kafka import OFFSET_END, DeserializingConsumer, TopicPartition
        from confluent_kafka.schema_registry import SchemaRegistryClient
        from confluent_kafka.schema_registry.avro import AvroDeserializer

        try:
            cliente = SchemaRegistryClient({"url": self.registro})
            consumidor = DeserializingConsumer({
                "bootstrap.servers": self.bootstrap,
                "group.id": f"latencia-{self.medicao.execucao_id}",
                "enable.auto.commit": False,
                "fetch.wait.max.ms": 10,
                "fetch.min.bytes": 1,
                "value.deserializer": AvroDeserializer(cliente),
            })
            metadados = consumidor.list_topics(TOPICO, timeout=15).topics[TOPICO]
            consumidor.assign([TopicPartition(TOPICO, p, OFFSET_END) for p in metadados.partitions])
            # Força a resolução do OFFSET_END antes da primeira sonda.
            consumidor.poll(0.5)
            self.pronto.set()
            while not self.parar.is_set():
                msg = consumidor.poll(0.05)
                chegada = time.monotonic()
                if msg is None or msg.error() or msg.value() is None:
                    continue
                marca = str((msg.value().get("after") or {}).get("execucao_id"))
                with self.medicao.trava:
                    # Marcas de outras rodadas também chegam; o relatório só usa as enviadas.
                    self.medicao.recebidas.setdefault(marca, chegada)
            consumidor.close()
        except Exception as erro:  # o processo principal relata
            self.erro = erro
            self.pronto.set()


def medir(
    dsn: str,
    duracao_s: float,
    intervalo_s: float,
    bootstrap: str | None = None,
    registro: str | None = None,
    prazo_s: float = 30.0,
) -> dict[str, Any]:
    medicao = Medicao(execucao_id=str(uuid.uuid4()), intervalo_s=intervalo_s, prazo_s=prazo_s)
    leitor = Leitor(
        medicao,
        bootstrap or os.environ.get("KAFKA_BOOTSTRAP", "127.0.0.1:19092"),
        registro or os.environ.get("CONTRATOS_REGISTRO", "http://127.0.0.1:18081"),
    )
    leitor.start()
    leitor.pronto.wait(60)
    if leitor.erro:
        raise leitor.erro
    inicio_real = datetime.now(UTC).isoformat(timespec="seconds")
    inicio = time.monotonic()
    rodada = uuid.UUID(medicao.execucao_id)
    with psycopg.connect(dsn) as conn:
        proxima = inicio
        numero = 0
        while time.monotonic() - inicio < duracao_s:
            # O papel `simulador` só tem INSERT na sonda (sem SELECT, então sem RETURNING): cada
            # amostra leva a própria marca, UUIDv5 da rodada + número, na coluna `execucao_id`.
            marca = str(uuid.uuid5(rodada, str(numero)))
            numero += 1
            conn.execute(
                "INSERT INTO monitoramento.sonda_latencia (execucao_id) VALUES (%s)", (marca,)
            )
            antes_do_commit = time.monotonic()
            conn.commit()
            with medicao.trava:
                medicao.enviadas[marca] = antes_do_commit
            proxima += intervalo_s
            time.sleep(max(0.0, proxima - time.monotonic()))
    fim = time.monotonic()
    # Espera as últimas sondas chegarem (até o prazo).
    while time.monotonic() - fim < prazo_s:
        with medicao.trava:
            if len(medicao.recebidas) >= len(medicao.enviadas):
                break
        time.sleep(0.2)
    leitor.parar.set()
    leitor.join(10)
    resultado = relatorio(medicao, 0.0, fim - inicio, agora=time.monotonic() + prazo_s)
    resultado["inicio"] = inicio_real
    resultado["fim"] = datetime.now(UTC).isoformat(timespec="seconds")
    return resultado


def main(argv: list[str] | None = None) -> int:
    from db.conexao import PreCondicao, dsn_simulador

    parser = argparse.ArgumentParser(prog="python -m connect.latencia")
    parser.add_argument("--duracao-min", type=float, default=30)
    parser.add_argument("--intervalo-s", type=float, default=2)
    parser.add_argument("--saida", type=Path)
    args = parser.parse_args(argv)
    try:
        resultado = medir(dsn_simulador(), args.duracao_min * 60, args.intervalo_s)
    except PreCondicao as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    except Exception as erro:
        log.erro("latencia_falhou", f"{type(erro).__name__}: {erro}")
        return 1
    texto = json.dumps(resultado, indent=2, ensure_ascii=False)
    print(texto)
    if args.saida:
        args.saida.parent.mkdir(parents=True, exist_ok=True)
        args.saida.write_text(texto + "\n", encoding="utf-8")
    log.info("latencia_concluida", execucao_id=resultado["execucao_id"],
             amostras=resultado["amostras"], perdidas=resultado["perdidas"],
             p95_ms=resultado["p95_ms"], ok=resultado["ok"])
    return 0 if resultado["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
