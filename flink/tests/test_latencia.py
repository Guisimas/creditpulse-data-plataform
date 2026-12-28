"""Testes de `flink/latencia.py`: séries, pareamento, percentis e critério."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

from flink import latencia as la

T0 = datetime(2026, 12, 13, 12, 0, tzinfo=UTC)


def _s(segundos: float) -> datetime:
    return T0 + timedelta(seconds=segundos)


def test_mudanca_so_pareia_quando_saldo_e_status_chegaram():
    m = la.Medicao()
    la.registrar_mudancas(m, [(1, Decimal("90.00"), "ativo", _s(0))])
    # O serving ainda mostra a versão anterior: não pareia.
    assert la.parear_mudancas(m, [(1, Decimal("100.00"), "ativo", _s(1))]) == 0
    assert la.parear_mudancas(m, [(1, Decimal("90.00"), "ativo", _s(2.5))]) == 1
    assert m.contrato_ms == [2500.0]
    assert m.pendentes == {}


def test_mudanca_mais_recente_substitui_a_pendente():
    m = la.Medicao()
    la.registrar_mudancas(m, [(1, Decimal("90.00"), "ativo", _s(0))])
    la.registrar_mudancas(m, [(1, Decimal("0.00"), "liquidado", _s(1))])
    assert m.substituidas == 1
    la.parear_mudancas(m, [(1, Decimal("0.00"), "liquidado", _s(3))])
    assert m.contrato_ms == [2000.0]


def test_chegada_anterior_a_origem_nao_conta():
    m = la.Medicao()
    la.registrar_mudancas(m, [(1, Decimal("90.00"), "ativo", _s(10))])
    assert la.parear_mudancas(m, [(1, Decimal("90.00"), "ativo", _s(5))]) == 0


def test_fechamento_uma_amostra_por_contrato_e_dia():
    m = la.Medicao()
    dia = date(2026, 3, 2)
    m.fechamentos[dia] = _s(0)
    la.registrar_fechamento_amostras(m, dia, [(1, _s(3)), (2, _s(4))])
    la.registrar_fechamento_amostras(m, dia, [(1, _s(9)), (3, _s(5))])
    assert sorted(m.fechamento_ms) == [3000.0, 4000.0, 5000.0]


def test_percentis_nearest_rank_e_serie_junta():
    m = la.Medicao()
    m.contrato_ms = [float(i) for i in range(1, 501)]
    m.fechamento_ms = [float(i) for i in range(501, 1001)]
    rel = la.relatorio(m, T0, _s(60), 5, _s(60))
    assert rel["total"]["amostras"] == 1000
    assert rel["total"]["p50_ms"] == 500.0
    assert rel["total"]["p95_ms"] == 950.0
    assert rel["total"]["p99_ms"] == 990.0
    assert rel["mudancas_contrato"]["amostras"] == 500
    assert rel["ok"] is True


def test_criterio_exige_p95_abaixo_de_15_s_e_mil_amostras():
    m = la.Medicao()
    m.contrato_ms = [100.0] * 999
    assert la.relatorio(m, T0, _s(60), 5, _s(60))["ok"] is False
    m.contrato_ms = [100.0] * 900 + [15_000.0] * 100
    assert la.relatorio(m, T0, _s(60), 5, _s(60))["ok"] is False
    m.contrato_ms = [100.0] * 900 + [14_999.0] * 100
    assert la.relatorio(m, T0, _s(60), 5, _s(60))["ok"] is True


def test_sem_par_conta_as_pendentes_velhas():
    m = la.Medicao()
    la.registrar_mudancas(m, [(1, Decimal("1.00"), "ativo", _s(0)),
                              (2, Decimal("1.00"), "ativo", _s(100))])
    rel = la.relatorio(m, T0, _s(130), 5, _s(130))
    assert rel["sem_par"] == 1


def test_janela_movel_so_guarda_o_periodo_e_solta_o_que_a_medicao_nao_usa():
    relogio = [0.0]
    janela = la.JanelaMovel(300, relogio=lambda: relogio[0])
    m = la.Medicao()
    m.contrato_ms = [1000.0]
    m.fechamento_ms = [2000.0]
    dias = [date(2026, 3, d) for d in (1, 2, 3)]
    m.fechamentos = {d: _s(0) for d in dias}
    m.vistos = {(d, 1) for d in dias}
    la.registrar_mudancas(m, [(1, Decimal("1.00"), "ativo", _s(0)),
                              (2, Decimal("1.00"), "ativo", _s(100))])
    janela.recolher(m, agora=_s(130))
    assert sorted(janela.valores()) == [1000.0, 2000.0]
    assert m.contrato_ms == m.fechamento_ms == []
    assert set(m.pendentes) == {2}, "acima do prazo, a mudança não terá par"
    assert m.vistos == {(dias[1], 1), (dias[2], 1)}
    relogio[0] = 200
    m.contrato_ms = [3000.0]
    janela.recolher(m, agora=_s(200))
    relogio[0] = 301
    assert janela.valores() == [3000.0], "a amostra velha saiu"
