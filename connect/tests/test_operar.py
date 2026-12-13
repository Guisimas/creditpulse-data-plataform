"""Operação da captura: detecção do fim do retrato e higienização de traces (sem contêiner)."""

from __future__ import annotations

from connect.connect_api import higienizar, resumir_trace
from connect.operar import carregar_config, retrato_concluido

METRICAS = """# HELP debezium_metrics_snapshotcompleted
debezium_metrics_snapshotcompleted{plugin="postgres",context="snapshot",server="cdc",} {valor}
debezium_metrics_snapshotrunning{plugin="postgres",context="snapshot",server="cdc",} 0.0
"""


def test_retrato_concluido():
    assert retrato_concluido(METRICAS.replace("{valor}", "1.0")) is True
    assert retrato_concluido(METRICAS.replace("{valor}", "0.0")) is False
    assert retrato_concluido("") is False


def test_config_carrega_como_texto():
    config = carregar_config()
    assert config["slot.name"] == "creditpulse_slot"


def test_higienizar_trace():
    trace = (
        'org.postgresql.util.PSQLException: FATAL: password authentication failed for '
        'user "debezium" at srv-cp.postgres.database.azure.com password=abc123 '
        "postgresql://debezium:abc123@host:5432/oltp"
    )
    limpo = higienizar(trace, segredos=("abc123",))
    assert "abc123" not in limpo
    assert "srv-cp.postgres.database.azure.com" not in limpo
    assert "postgresql://" not in limpo


def test_resumo_do_trace_mantem_as_causas():
    trace = (
        "org.apache.kafka.connect.errors.ConnectException: Tolerance exceeded in error handler\n"
        + "\tat org.apache.kafka.Foo.bar(Foo.java:1)\n" * 40
        + "Caused by: org.apache.kafka.connect.errors.DataException: Failed to serialize Avro\n"
        + "\tat io.confluent.X.y(X.java:2)\n" * 20
        + "Caused by: RestClientException: Schema being registered is incompatible with an "
        "earlier schema; error code: 409\n"
    )
    resumo = resumir_trace(trace)
    assert resumo.splitlines() == [
        "org.apache.kafka.connect.errors.ConnectException: Tolerance exceeded in error handler",
        "Caused by: org.apache.kafka.connect.errors.DataException: Failed to serialize Avro",
        "Caused by: RestClientException: Schema being registered is incompatible with an "
        "earlier schema; error code: 409",
    ]
    assert "\tat " not in resumo


def test_resumo_corta_causa_longa_sem_esconder_as_seguintes():
    schema = '{"type":"record","fields":[' + '{"name":"x","type":"long"},' * 200 + ']}'
    trace = (
        "ConnectException: falhou\n"
        f"Caused by: SerializationException: Error registering Avro schema{schema}\n"
        "Caused by: RestClientException: Schema being registered is incompatible\n"
    )
    resumo = resumir_trace(trace).splitlines()
    assert len(resumo[1]) <= 302
    assert resumo[-1] == "Caused by: RestClientException: Schema being registered is incompatible"
