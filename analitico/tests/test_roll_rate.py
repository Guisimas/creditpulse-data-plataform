"""Roll rate: faixa no fim do mês anterior → faixa no fim do mês, com os destinos de saída."""

from __future__ import annotations

import random
from collections import defaultdict
from datetime import date
from decimal import Decimal

from analitico import roll_rate
from analitico.tests.conftest import HistoricoFake


def _calcular(spark, historico, data_referencia):
    estado = historico.estado(spark)
    return roll_rate.calcular(estado["contrato"], estado["parcela"], data_referencia,
                              dias_baixa=180).collect()


def test_base_no_fim_do_mes_anterior_e_destinos_de_saida(spark, historico):
    em_dia = historico.contrato(historico.cliente(), date(2025, 1, 10), prazo=12)
    _ = em_dia
    # Parcela 1 (10/02) paga com 25 dias: em 28/02 está em 1_30; em 31/03, em dia de novo.
    historico.contrato(historico.cliente(), date(2025, 1, 10), prazo=12, atrasos={1: 25})
    # Liquida em março: duas parcelas, a última paga em 10/03.
    historico.contrato(historico.cliente(), date(2025, 1, 10), prazo=2)
    linhas = [r for r in _calcular(spark, historico, date(2025, 3, 31))
              if r.mes_referencia == "2025-03"]
    pares = {(r.faixa_origem, r.faixa_destino): r for r in linhas}
    assert set(pares) == {("em_dia", "em_dia"), ("em_dia", "liquidado"), ("1_30", "em_dia")}
    assert pares[("em_dia", "em_dia")].qtd_contratos == 1
    assert pares[("em_dia", "em_dia")].pct == Decimal("50.0000")
    assert pares[("em_dia", "liquidado")].pct == Decimal("50.0000")
    assert pares[("1_30", "em_dia")].pct == Decimal("100.0000")
    # O saldo é o do fim do mês anterior: 11 parcelas em aberto em 28/02.
    parcela = (Decimal("1000.00") * Decimal("1.03") / 12).quantize(Decimal("0.01"))
    assert pares[("em_dia", "em_dia")].saldo == 11 * parcela


def test_baixa_no_mes_vira_destino_baixado(spark, historico):
    historico.contrato(historico.cliente(), date(2025, 1, 10), atrasos={1: None})
    # A parcela 1 vence em 10/02; a baixa é em 10/08 (181 dias). Em 31/07 está em mais_90.
    linhas = {r.mes_referencia: r for r in _calcular(spark, historico, date(2025, 9, 30))}
    assert (linhas["2025-08"].faixa_origem, linhas["2025-08"].faixa_destino) == (
        "mais_90", "baixado_prejuizo")
    assert "2025-09" not in linhas  # fora da carteira: nenhuma origem


def test_so_meses_terminados(spark, historico):
    historico.contrato(historico.cliente(), date(2025, 1, 10))
    meses = {r.mes_referencia for r in _calcular(spark, historico, date(2025, 4, 29))}
    assert meses == {"2025-02", "2025-03"}  # janeiro não tem base; abril não terminou


def test_soma_exatamente_100_por_origem_mes_e_modalidade(spark):
    """Propriedade: com qualquer carteira, a soma por origem é 100,0000, e a diferença do
    arredondamento vai para o maior percentual."""
    sorteio = random.Random(20261229)
    historico = HistoricoFake()
    for _ in range(70):
        atrasos = {n: sorteio.choice([0, 0, 0, 5, 20, 45, 75, None])
                   for n in range(1, 4)}
        historico.contrato(historico.cliente(), date(2025, sorteio.randint(1, 3),
                                                     sorteio.randint(1, 28)),
                           prazo=sorteio.choice([3, 6, 12]), produto_id=sorteio.choice([1, 2, 3]),
                           atrasos=atrasos)
    linhas = _calcular(spark, historico, date(2025, 10, 31))
    somas: dict[tuple, Decimal] = defaultdict(Decimal)
    for r in linhas:
        somas[(r.mes_referencia, r.modalidade, r.faixa_origem)] += r.pct
        assert r.qtd_contratos > 0 and r.saldo >= 0
        assert r.pct == r.pct.quantize(Decimal("0.0001"))
    assert somas and all(v == Decimal("100.0000") for v in somas.values()), somas
    # Um caso que exige o ajuste: três destinos de 1/3 cada.
    ajustado = roll_rate.ajustar([("a", 1), ("b", 1), ("c", 1)])
    assert sum(ajustado.values()) == Decimal("100.0000")
    assert sorted(ajustado.values()) == [Decimal("33.3333"), Decimal("33.3333"),
                                         Decimal("33.3334")]
