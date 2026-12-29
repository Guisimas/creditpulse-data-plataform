"""Regra da carga diária atrasada, com o relógio simulado (a carga em si é da fase 6)."""

from __future__ import annotations

from datetime import UTC, date, datetime

import pytest

from observability.monitor.__main__ import ler_inicio_da_carga
from observability.monitor.coletas import carga_atrasada

INICIO = date(2027, 1, 10)


def _utc(dia: int, hora: int, minuto: int = 0) -> datetime:
    return datetime(2027, 1, dia, hora, minuto, tzinfo=UTC)


@pytest.mark.parametrize(("agora", "inicio", "ultima", "atrasada"), [
    (_utc(10, 15), None, None, False),                  # sem data de início, nunca cobra
    (_utc(9, 15), INICIO, None, False),                 # antes do início
    (_utc(10, 10, 59), INICIO, None, False),            # 7h59 em Brasília
    (_utc(10, 11), INICIO, None, True),                 # 8h, e nunca houve carga
    (_utc(10, 11), INICIO, _utc(9, 9), True),           # só a de ontem
    (_utc(10, 11), INICIO, _utc(10, 9), False),         # a de hoje, às 6h
    (_utc(10, 11), INICIO, _utc(10, 2), True),          # 23h de ontem em Brasília
    (_utc(11, 2), INICIO, _utc(10, 9), False),          # 23h do dia 10: a carga dele já saiu
    (_utc(11, 2), INICIO, None, True),                  # 23h do dia 10, sem carga
])
def test_atraso(agora, inicio, ultima, atrasada):
    assert carga_atrasada(agora, inicio, ultima) is atrasada


def test_data_de_inicio_vazia_ou_invalida():
    assert ler_inicio_da_carga("") is None
    assert ler_inicio_da_carga(" 2027-01-10 ") == INICIO
    with pytest.raises(ValueError):
        ler_inicio_da_carga("10/01/2027")
