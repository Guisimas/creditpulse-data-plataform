"""O Postgres some por mais de um minuto com a captura ativa, como no reinício do serviço da nuvem.

`test_captura.py` já cobre o reinício de poucos segundos. Aqui, a queda é longa o bastante para o
Debezium desistir: a tarefa fica em falha, e quem a religa é o `monitor-saude`.
"""

from __future__ import annotations

import time

import pytest

from connect.reconciliar import ler_topicos, reconciliar_estado
from connect.tests.conftest import esperar_ate, simular_ao_vivo
from observability.monitor.coletas import Conector

pytestmark = pytest.mark.lento

QUEDA_S = 90


def _retratos(pilha) -> int:
    return sum(1 for _, _, v in ler_topicos(["cdc.core.contrato"], pilha.bootstrap, pilha.registro)
               if v and v["op"] == "r")


def test_captura_volta_sozinha_de_uma_queda_longa_do_banco(captura):
    api = captura.api()
    antes = _retratos(captura)
    simulador = simular_ao_vivo(captura, duracao_s=20)
    time.sleep(8)
    captura.reiniciar("postgres", brusco=True, pausa_s=QUEDA_S)
    # O monitor, como em produção: uma leitura a cada poucos segundos.
    conector = Conector(api)

    def voltou() -> bool:
        conector()
        estado = api.estado()
        return bool(estado["tarefas"]) and set(estado["tarefas"]) == {"RUNNING"}

    esperar_ate(voltou, timeout_s=300, passo_s=5)
    assert conector.reinicios >= 1, "a queda foi curta demais para provar o reinício"
    simulador.join(180)
    relatorio = reconciliar_estado(captura.dsn_debezium, captura.bootstrap, captura.registro,
                                   espera_simulador_s=3)
    assert relatorio["ok"], [t for t in relatorio["tabelas"] if not t["ok"]]
    assert _retratos(captura) == antes, "a captura retoma do slot, sem retrato novo"
