"""Retratos do PD: datas de observação, rótulo de 12 meses e features sem vazamento."""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal

import pytest

from analitico import features
from analitico.tests.conftest import HistoricoFake

T = date(2025, 3, 31)


def test_datas_de_observacao_com_12_meses_completos_depois():
    assert features.datas_observacao(date(2025, 1, 15), date(2026, 4, 30), 12) == [
        date(2025, 1, 31), date(2025, 2, 28), date(2025, 3, 31), date(2025, 4, 30)]
    assert features.datas_observacao(date(2025, 1, 15), date(2026, 4, 29), 12) == [
        date(2025, 1, 31), date(2025, 2, 28), date(2025, 3, 31)]
    assert features.datas_observacao(date(2025, 6, 1), date(2026, 4, 30), 12) == []


def _retratos(spark, historico, datas, data_referencia=date(2026, 4, 30)):
    estado = historico.estado(spark)
    return {(r.contrato_id, r.data_observacao): r for r in features.retratos(
        estado, datas, data_referencia, horizonte_meses=12, dias_baixa=180).collect()}


def test_rotulo_pelo_atraso_acima_de_90_no_horizonte(spark):
    historico = HistoricoFake(ate=date(2026, 4, 30))
    cliente = historico.cliente()
    bom = historico.contrato(cliente, date(2025, 1, 10), prazo=24)
    # Parcela 6 (10/07/2025) nunca paga: passa de 90 dias em 09/10/2025, dentro de (T, T+12m].
    ruim = historico.contrato(cliente, date(2025, 1, 10), prazo=24, atrasos={6: None})
    # Parcela 2 paga com 95 dias: passou de 90 em 11/06/2025, também no horizonte.
    curado = historico.contrato(historico.cliente(), date(2025, 1, 10), prazo=24,
                                atrasos={2: 95})
    retratos = _retratos(spark, historico, [T])
    assert retratos[(bom, T)].rotulo == 0
    assert retratos[(ruim, T)].rotulo == 1
    assert retratos[(curado, T)].rotulo == 1


def test_contrato_ja_em_mais_90_fica_fora(spark):
    historico = HistoricoFake(ate=date(2026, 4, 30))
    em_mais_90 = historico.contrato(historico.cliente(), date(2024, 11, 5), prazo=24,
                                    atrasos={1: None})  # vence 05/12/2024
    novo = historico.contrato(historico.cliente(), date(2025, 4, 2))
    retratos = _retratos(spark, historico, [T])
    assert (em_mais_90, T) not in retratos
    assert (novo, T) not in retratos  # contratado depois de T


def test_definicoes_das_features(spark):
    historico = HistoricoFake(ate=date(2026, 4, 30))
    cliente = historico.cliente(uf="BA", renda="2000.00", score=420)
    a = historico.contrato(cliente, date(2025, 1, 10), valor="1200.00", prazo=12,
                           produto_id=1, taxa="0.0200", atrasos={2: 30})  # 2: vence 10/03
    historico.contrato(cliente, date(2025, 2, 20), valor="600.00", prazo=6, produto_id=3)
    for hora in (1, 15, 23):
        historico.proposta(cliente, datetime(2025, 3, 31, hora))
    historico.proposta(cliente, datetime(2025, 3, 30, 23))  # fora das 24 h
    r = _retratos(spark, historico, [T])[(a, T)]
    parcela_a = (Decimal("1200.00") * Decimal("1.02") / 12).quantize(Decimal("0.01"))
    parcela_b = (Decimal("600.00") * Decimal("1.03") / 6).quantize(Decimal("0.01"))
    assert (r.modalidade, r.regiao, r.prazo_meses, r.mob) == ("consignado", "NE", 12, 2)
    assert r.dias_atraso == 21 and r.dias_atraso_max == 21
    assert r.qtd_propostas_24h == 3
    assert r.score_bureau == 420 and r.renda_mensal == pytest.approx(2000.0)
    assert r.taxa_juros_mensal == pytest.approx(0.02)
    # Em 31/03: a tem 11 parcelas em aberto (a 2 ainda não paga); b tem 5.
    assert r.saldo_total == pytest.approx(float(11 * parcela_a + 5 * parcela_b))
    # Parcelas que vencem até 30/04: a parcela 3 de a (10/04) e a parcela 2 de b (20/04).
    assert r.comprometimento_renda == pytest.approx(float(parcela_a + parcela_b) / 2000)


def test_nenhuma_feature_muda_com_eventos_depois_de_t(spark):
    def montar(com_futuro: bool) -> HistoricoFake:
        historico = HistoricoFake(ate=date(2026, 4, 30))
        cliente = historico.cliente()
        historico.contrato(cliente, date(2025, 1, 10), prazo=12,
                           atrasos={3: 60 if com_futuro else None, 2: 15})
        historico.contrato(historico.cliente(), date(2025, 2, 1), prazo=6, atrasos={2: 10})
        if com_futuro:
            historico.contrato(cliente, date(2025, 4, 3), prazo=6)  # depois de T
            historico.proposta(cliente, datetime(2025, 4, 1, 10))
        return historico

    colunas = [*features.NUMERICAS, *features.CATEGORICAS]
    sem = _retratos(spark, montar(False), [T])
    com = _retratos(spark, montar(True), [T])
    assert set(sem) <= set(com)
    for chave in sem:
        assert [getattr(sem[chave], c) for c in colunas] == [getattr(com[chave], c)
                                                             for c in colunas], chave


def test_escoragem_usa_todos_os_contratos_na_carteira(spark):
    historico = HistoricoFake(ate=date(2026, 4, 30))
    em_mais_90 = historico.contrato(historico.cliente(), date(2025, 11, 5), prazo=24,
                                    atrasos={1: None})
    liquidado = historico.contrato(historico.cliente(), date(2025, 1, 5), prazo=2)
    ativo = historico.contrato(historico.cliente(), date(2026, 1, 5))
    estado = historico.estado(spark)
    linhas = features.para_escorar(estado, date(2026, 4, 30), dias_baixa=180).collect()
    assert {r.contrato_id for r in linhas} == {em_mais_90, ativo}
    assert liquidado not in {r.contrato_id for r in linhas}
