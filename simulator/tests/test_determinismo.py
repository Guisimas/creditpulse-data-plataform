"""Mesma semente e configuração → mesmas linhas (FR-020, SC-006)."""

from __future__ import annotations

import io

from simulator.tests.conftest import carregar_reduzida, fotografia


def test_duas_cargas_com_a_mesma_semente_sao_identicas(carga_reduzida, banco_limpo):
    admin, simulador = banco_limpo
    resultado = carregar_reduzida(simulador, saida=io.StringIO())
    esperada = fotografia(carga_reduzida)
    obtida = fotografia(admin)
    assert obtida == esperada
    assert resultado["contagens"]["calendario_operacional"] == 365
