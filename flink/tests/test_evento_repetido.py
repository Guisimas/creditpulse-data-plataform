"""Um evento da captura gravado de novo, com outro offset, não muda nada no `serving`.

É o que o Debezium faz ao retomar depois de uma queda: repete o que já tinha gravado e ainda não
tinha confirmado no slot.
"""

from __future__ import annotations

import time

import pytest

from connect.tests.conftest import simular_ao_vivo
from flink import comparar, operar, reconciliar
from flink.tests.conftest import executar_sql

pytestmark = pytest.mark.lento

TABELAS = ("cliente", "proposta", "contrato", "parcela", "calendario_operacional")
POR_PARTICAO = 300  # cobre a carga ao vivo e um pouco do retrato


def _repetir(bootstrap: str) -> int:
    """Grava de novo, na mesma partição e na mesma ordem, o fim de cada tópico da captura."""
    from confluent_kafka import Consumer, Producer, TopicPartition

    c = Consumer({"bootstrap.servers": bootstrap, "group.id": "teste-repetir",
                  "enable.auto.commit": False, "enable.partition.eof": True})
    p = Producer({"bootstrap.servers": bootstrap})
    total = 0
    try:
        for topico in (f"cdc.core.{t}" for t in TABELAS):
            for particao in c.list_topics(topico, timeout=15).topics[topico].partitions:
                inicio, fim = c.get_watermark_offsets(TopicPartition(topico, particao), timeout=15)
                c.assign([TopicPartition(topico, particao, max(inicio, fim - POR_PARTICAO))])
                while (m := c.poll(20)) is not None and not m.error():
                    if m.offset() >= fim:
                        break
                    p.produce(topico, value=m.value(), key=m.key(), partition=particao)
                    total += 1
        assert p.flush(30) == 0
    finally:
        c.close()
    return total


def test_evento_repetido_da_captura_nao_muda_o_serving(streaming, monkeypatch):
    s = streaming(operar.ATIVOS)
    monkeypatch.setenv("KAFKA_BOOTSTRAP", s.captura.bootstrap)

    def quieto() -> None:
        reconciliar.esperar_estavel(
            lambda: operar.atraso_por_grupo(f"flink-{j}" for j in operar.ATIVOS), 75, 600)

    simular_ao_vivo(s.captura, duracao_s=40).join(180)
    quieto()
    antes = comparar.retrato(s.dsn_serving_admin)
    transicoes = executar_sql(s.dsn_serving_admin, "SELECT count(*) FROM serving.transicao_faixa")
    assert transicoes[0][0] > 0, "sem transições o teste não prova nada"

    assert _repetir(s.captura.bootstrap) > 100
    time.sleep(5)
    quieto()
    r = comparar.comparar(antes, comparar.retrato(s.dsn_serving_admin))
    assert r["ok"], {n: t for n, t in r["tabelas"].items() if not t["ok"]}
