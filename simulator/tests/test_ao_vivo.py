"""Modo ao vivo sobre um histórico reduzido (FR-025, SC-008).

`segundos_por_dia = 3` e `duracao_max_s` (parâmetro interno, contracts/configuracao-simulador.md)
mantêm o teste em segundos.
"""

from __future__ import annotations

import io
import json
from datetime import date

import psycopg
import pytest

from simulator import ao_vivo
from simulator.banco import Banco
from simulator.historico import CargaRecusada
from simulator.log_json import Log
from simulator.tests.conftest import carregar_reduzida, config_reduzida_dict

SEGUNDOS = 3
RITMO = 50


def config_ao_vivo():
    cfg = config_reduzida_dict()
    cfg["ao_vivo"].update({"segundos_por_dia": SEGUNDOS, "ritmo_originacao": RITMO})
    return cfg


def rodar_ao_vivo(dsn_simulador: str, duracao_s: float, **kwargs):
    log = io.StringIO()
    banco = Banco(dsn_simulador, Log(log), espera_inicial_s=0.05)
    try:
        resultado = ao_vivo.executar(
            config_ao_vivo(), banco, banco.log, duracao_max_s=duracao_s, **kwargs
        )
    finally:
        banco.fechar()
    return resultado, [json.loads(linha) for linha in log.getvalue().splitlines()]


@pytest.fixture(scope="module")
def ao_vivo_rodado(postgres_servidor):
    from simulator.tests.conftest import novo_banco_migrado

    admin, simulador = novo_banco_migrado(postgres_servidor)
    carregar_reduzida(simulador, saida=io.StringIO())
    resultado, eventos = rodar_ao_vivo(simulador, 3 * SEGUNDOS)
    return admin, resultado, eventos


def test_dias_fechados_em_sequencia_depois_do_historico(ao_vivo_rodado):
    admin, resultado, _ = ao_vivo_rodado
    assert resultado["dias_fechados"] == [date(2026, 1, 1), date(2026, 1, 2), date(2026, 1, 3)]
    with psycopg.connect(admin) as conn:
        dias = conn.execute(
            "SELECT count(*), max(data_referencia) FROM core.calendario_operacional"
        ).fetchone()
    assert dias == (368, date(2026, 1, 3))


def test_ritmo_da_originacao_a_20_por_cento_e_contagens_a_parte(ao_vivo_rodado):
    _, _, eventos = ao_vivo_rodado
    minutos = [e for e in eventos if e["evento"] == "minuto_ao_vivo"]
    assert len(minutos) == 3
    for minuto in minutos:
        assert minuto["ritmo_configurado"] == RITMO
        assert 0.8 * RITMO <= minuto["ritmo_medido"] <= 1.2 * RITMO, minuto
        assert minuto["linhas_pagamento"] >= 0
        assert minuto["linhas_fechamento"] >= 1  # ao menos a linha do calendário
        assert minuto["data_referencia"]
    assert sum(m["linhas_pagamento"] for m in minutos) > 0


def test_parcelas_que_vencem_sem_pagamento_ficam_vencidas(ao_vivo_rodado):
    admin, _, _ = ao_vivo_rodado
    with psycopg.connect(admin) as conn:
        abertas = conn.execute(
            "SELECT count(*) FROM core.parcela "
            "WHERE status = 'aberta' AND data_vencimento <= date '2026-01-03'"
        ).fetchone()[0]
        novas = conn.execute(
            "SELECT count(*) FROM core.proposta WHERE criado_em >= timestamptz '2026-01-01 03:00Z'"
        ).fetchone()[0]
    assert abertas == 0
    assert novas > 0


def test_para_por_duracao_maxima(ao_vivo_rodado):
    _, resultado, eventos = ao_vivo_rodado
    assert resultado["motivo"] == "max_minutos"
    fim = [e for e in eventos if e["evento"] == "ao_vivo_encerrado"]
    assert fim == [fim[0]] and fim[0]["motivo"] == "max_minutos" and fim[0]["dias_fechados"] == 3


def test_recusa_sem_historico(banco_limpo):
    _, simulador = banco_limpo
    with pytest.raises(CargaRecusada, match="make seed"):
        rodar_ao_vivo(simulador, SEGUNDOS)
