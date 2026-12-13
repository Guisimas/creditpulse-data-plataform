"""Operação da captura: detecção do fim do retrato e higienização de traces (sem contêiner)."""

from __future__ import annotations

from connect.connect_api import higienizar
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
