"""Dias de atraso, faixa, presença na carteira e saldo numa data passada."""

from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal

import pytest

from analitico import calendario
from analitico.faixas import coluna_faixa, faixa_de


@pytest.mark.parametrize(
    ("dias", "faixa"),
    [(0, "em_dia"), (1, "1_30"), (30, "1_30"), (31, "31_60"), (60, "31_60"), (61, "61_90"),
     (90, "61_90"), (91, "mais_90"), (-3, "em_dia")],
)
def test_fronteiras_das_faixas_iguais_as_do_streaming(spark, dias, faixa):
    assert faixa_de(dias) == faixa
    linha = spark.createDataFrame([(dias,)], "dias INT").select(coluna_faixa("dias").alias("f"))
    assert linha.first().f == faixa


def test_fins_de_mes():
    assert calendario.fim_do_mes(date(2024, 2, 10)) == date(2024, 2, 29)
    assert calendario.fins_de_mes(date(2025, 1, 31), date(2025, 4, 29)) == [
        date(2025, 1, 31), date(2025, 2, 28), date(2025, 3, 31)]
    assert calendario.somar_meses(date(2025, 1, 31), 1) == date(2025, 2, 28)
    assert calendario.fim_do_mes(calendario.somar_meses(date(2025, 4, 30), 12)) == date(2026, 4,
                                                                                       30)


def _contrato(historico, atrasos, inicio=date(2025, 1, 10), prazo=6):
    cliente = historico.cliente()
    return historico.contrato(cliente, inicio, prazo=prazo, atrasos=atrasos)


def _na_data(spark, historico, datas):
    estado = historico.estado(spark)
    linhas = calendario.carteira_em(
        estado["contrato"], estado["parcela"], calendario.datas(spark, datas), dias_baixa=180,
    ).collect()
    return {(r.contrato_id, r.data): r for r in linhas}


def test_dias_de_atraso_numa_data_passada(spark, historico):
    # Parcela 1 vence em 10/02 e é paga com 20 dias de atraso (02/03); a 2 vence em 10/03 e nunca é
    # paga; a 3 (10/04) é paga no dia.
    contrato = _contrato(historico, {1: 20, 2: None})
    v1, v2 = date(2025, 2, 10), date(2025, 3, 10)
    casos = {
        v1: 0,                                   # vence no dia: ainda não está em atraso
        v1 + timedelta(days=1): 1,
        date(2025, 3, 1): (date(2025, 3, 1) - v1).days,
        date(2025, 3, 2): 0,                     # paga no dia 02/03: conta como paga
        v2 + timedelta(days=1): 1,
        date(2025, 6, 30): (date(2025, 6, 30) - v2).days,
    }
    resultado = _na_data(spark, historico, list(casos))
    for dia, esperado in casos.items():
        assert resultado[(contrato, dia)].dias_atraso == esperado, dia
        assert resultado[(contrato, dia)].faixa == faixa_de(esperado)


def test_parcela_paga_antes_do_vencimento_nao_atrasa(spark, historico):
    contrato = _contrato(historico, {1: -5})
    resultado = _na_data(spark, historico, [date(2025, 2, 20)])
    assert resultado[(contrato, date(2025, 2, 20))].dias_atraso == 0


def test_presenca_na_carteira(spark, historico):
    contratado = _contrato(historico, {}, inicio=date(2025, 3, 15), prazo=2)  # liquida em 15/05
    baixado = _contrato(historico, {1: None}, inicio=date(2025, 1, 10), prazo=12)
    # A parcela 1 vence em 10/02; a baixa é no primeiro dia com mais de 180 dias de atraso.
    dia_baixa = date(2025, 2, 10) + timedelta(days=181)
    datas = [date(2025, 3, 14), date(2025, 3, 15), date(2025, 5, 14), date(2025, 5, 15),
             dia_baixa - timedelta(days=1), dia_baixa]
    resultado = _na_data(spark, historico, datas)
    assert (contratado, date(2025, 3, 14)) not in resultado   # antes da contratação
    assert (contratado, date(2025, 3, 15)) in resultado
    assert (contratado, date(2025, 5, 14)) in resultado
    assert (contratado, date(2025, 5, 15)) not in resultado   # liquidado no dia
    assert resultado[(baixado, dia_baixa - timedelta(days=1))].dias_atraso == 180
    assert (baixado, dia_baixa) not in resultado              # baixado no dia


def test_saidas_da_carteira(spark, historico):
    liquidado = _contrato(historico, {2: 3}, inicio=date(2025, 1, 10), prazo=2)
    baixado = _contrato(historico, {1: None})
    ativo = _contrato(historico, {}, inicio=date(2025, 11, 1), prazo=12)
    estado = historico.estado(spark)
    saidas = {r.contrato_id: r for r in calendario.saidas(
        estado["contrato"], estado["parcela"], dias_baixa=180).collect()}
    assert saidas[liquidado].data_saida == date(2025, 3, 13)
    assert saidas[liquidado].motivo_saida == "liquidado"
    assert saidas[baixado].data_saida == date(2025, 2, 10) + timedelta(days=181)
    assert saidas[baixado].motivo_saida == "baixado_prejuizo"
    assert saidas[ativo].data_saida is None


def test_saldo_numa_data_passada(spark, historico):
    contrato = _contrato(historico, {2: 10}, prazo=3)
    parcela = (Decimal("1000.00") * Decimal("1.03") / 3).quantize(Decimal("0.01"))
    resultado = _na_data(spark, historico, [date(2025, 1, 10), date(2025, 2, 10),
                                            date(2025, 3, 15), date(2025, 3, 20)])
    assert resultado[(contrato, date(2025, 1, 10))].saldo == 3 * parcela
    assert resultado[(contrato, date(2025, 2, 10))].saldo == 2 * parcela  # paga no dia
    assert resultado[(contrato, date(2025, 3, 15))].saldo == 2 * parcela  # a 2 ainda em aberto
    assert resultado[(contrato, date(2025, 3, 20))].saldo == parcela


def test_primeiro_dia_acima_de_x_dias(spark, historico):
    contrato = _contrato(historico, {1: 45, 3: None})
    estado = historico.estado(spark)
    linhas = {r.contrato_id: r.dia for r in
              calendario.primeiro_dia_acima(estado["parcela"], 30).collect()}
    # A parcela 1 (10/02) passa de 30 dias em 13/03, antes de ser paga com 45 dias de atraso.
    assert linhas[contrato] == date(2025, 2, 10) + timedelta(days=31)
    linhas = {r.contrato_id: r.dia for r in
              calendario.primeiro_dia_acima(estado["parcela"], 60).collect()}
    assert linhas[contrato] == date(2025, 4, 10) + timedelta(days=61)  # só a parcela 3
