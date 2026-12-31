"""Curva de safra: acumulada, ponderada pelo valor contratado, só com MOBs já terminados."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

from analitico import safra
from analitico.tests.conftest import HistoricoFake


def _calcular(spark, historico, data_referencia, minimo=1):
    estado = historico.estado(spark)
    linhas = safra.calcular(estado["contrato"], estado["parcela"], data_referencia,
                            min_contratos=minimo).collect()
    return {(r.safra, r.modalidade, r.mob): r for r in linhas}


def test_mob_zero_e_o_fim_do_mes_da_safra_e_so_mobs_terminados(spark, historico):
    cliente = historico.cliente()
    historico.contrato(cliente, date(2025, 1, 5), atrasos={1: None})  # vence 05/02, nunca paga
    curva = _calcular(spark, historico, date(2025, 5, 15))
    assert sorted(m for (_, _, m) in curva) == [0, 1, 2, 3]  # fins de jan, fev, mar e abr
    # Passa de 30 dias em 08/03 (MOB 2), de 60 em 07/04 (MOB 3) e de 90 só em 07/05 (MOB 4).
    assert [curva[("2025-01", "pessoal", m)].over30_pct for m in range(4)] == [
        Decimal("0.0000"), Decimal("0.0000"), Decimal("100.0000"), Decimal("100.0000")]
    assert curva[("2025-01", "pessoal", 3)].over60_pct == Decimal("100.0000")
    assert curva[("2025-01", "pessoal", 3)].over90_pct == Decimal("0.0000")
    # O dia de referência no fim do mês já conta o MOB daquele mês.
    assert max(m for (_, _, m) in _calcular(spark, historico, date(2025, 5, 31))) == 4


def test_ponderada_pelo_valor_contratado_e_acumulada(spark, historico):
    bom, ruim = historico.cliente(), historico.cliente()
    historico.contrato(bom, date(2025, 2, 10), valor="1000.00")
    # Paga a parcela 1 com 100 dias de atraso: passou de 90 dias, mas depois ficou em dia.
    historico.contrato(ruim, date(2025, 2, 10), valor="3000.00", atrasos={1: 100})
    curva = _calcular(spark, historico, date(2025, 12, 31))
    linhas = sorted((m, r) for (s, _, m), r in curva.items() if s == "2025-02")
    assert linhas[-1][1].qtd_contratos == 2
    assert linhas[-1][1].saldo_inicial == Decimal("4000.00")
    assert linhas[-1][1].over90_pct == Decimal("75.0000")
    for campo in ("over30_pct", "over60_pct", "over90_pct"):
        valores = [getattr(r, campo) for _, r in linhas]
        assert valores == sorted(valores), campo  # nunca diminui, mesmo depois da cura
    assert all(r.over30_pct >= r.over60_pct >= r.over90_pct for _, r in linhas)


def test_safra_com_poucos_contratos_na_modalidade_nao_gera_linha(spark):
    historico = HistoricoFake()
    for _ in range(30):
        historico.contrato(historico.cliente(), date(2025, 3, 3), produto_id=1)
    for _ in range(29):
        historico.contrato(historico.cliente(), date(2025, 3, 3), produto_id=3)
    curva = _calcular(spark, historico, date(2025, 6, 30), minimo=30)
    assert {(s, mod) for (s, mod, _) in curva} == {("2025-03", "consignado")}
    assert all(r.qtd_contratos == 30 for r in curva.values())


def _historico_com_safra_piorada() -> HistoricoFake:
    """Seis safras de 20 contratos em duas modalidades; a de abril com o dobro de inadimplência,
    como o simulador faz com a safra piorada de propósito."""
    historico = HistoricoFake()
    for mes in range(1, 7):
        for i in range(20):
            produto = 1 if i % 2 else 2
            # Uma parte nunca paga a primeira parcela (passa de 90 dias até o MOB 4); outra paga
            # com 40 dias de atraso.
            limite = 6 if mes == 4 else 2 + mes % 2
            atrasos = {1: None} if i < limite else ({1: 40} if i < limite + 3 else {})
            historico.contrato(historico.cliente(), date(2025, mes, 1 + i % 25),
                               valor=f"{1000 + 100 * (i % 4)}.00", produto_id=produto,
                               atrasos=atrasos)
    return historico


def test_safra_piorada_e_a_pior_curva_a_partir_do_mob_4(spark):
    historico = _historico_com_safra_piorada()
    estado = historico.estado(spark)
    por_modalidade = safra.calcular(estado["contrato"], estado["parcela"], date(2025, 12, 31),
                                    min_contratos=1)
    total = {(r.safra, r.mob): r.over90_pct for r in safra.somar_modalidades(por_modalidade)
             .collect()}
    mobs = sorted({m for (s, m) in total if s == "2025-04" and m >= 4})
    assert mobs  # há MOBs a partir do 4 para comparar
    for mob in mobs:
        concorrentes = {s: v for (s, m), v in total.items() if m == mob}
        assert max(concorrentes, key=concorrentes.get) == "2025-04", (mob, concorrentes)
        assert sorted(concorrentes.values())[-1] > sorted(concorrentes.values())[-2]
