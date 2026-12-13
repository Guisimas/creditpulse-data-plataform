"""Sonda de latência: percentis, perdidas e critério (data-model.md, seção 3.2; research C5)."""

from __future__ import annotations

from connect.latencia import Medicao, percentil, relatorio


def test_percentil_nearest_rank():
    valores = list(range(1, 101))  # 1..100
    assert percentil(valores, 50) == 50
    assert percentil(valores, 95) == 95
    assert percentil(valores, 99) == 99
    assert percentil(valores, 100) == 100
    assert percentil([7], 95) == 7
    assert percentil([], 95) is None


def _medicao(n: int, lat_ms: float, perdidas: int = 0) -> Medicao:
    m = Medicao(execucao_id="e", intervalo_s=2.0, prazo_s=30.0)
    for i in range(n):
        m.enviadas[i] = 100.0 + i * 2
        m.recebidas[i] = m.enviadas[i] + lat_ms / 1000
    for j in range(n, n + perdidas):
        m.enviadas[j] = 100.0 + j * 2
    return m


def test_relatorio_ok_com_amostras_suficientes():
    r = relatorio(_medicao(300, 250), inicio=0, fim=600, agora=10_000)
    assert r["amostras"] == 300
    assert r["perdidas"] == 0
    assert r["p95_ms"] == 250
    assert r["ok"] is True


def test_poucas_amostras_reprovam():
    assert relatorio(_medicao(299, 100), inicio=0, fim=600, agora=10_000)["ok"] is False


def test_p95_no_limite_reprova():
    assert relatorio(_medicao(400, 1000), inicio=0, fim=800, agora=10_000)["ok"] is False


def test_perdida_so_conta_depois_do_prazo():
    m = _medicao(300, 100, perdidas=1)
    enviada = m.enviadas[300]
    ainda_no_prazo = relatorio(m, inicio=0, fim=600, agora=enviada + 10)
    assert ainda_no_prazo["perdidas"] == 0 and ainda_no_prazo["pendentes"] == 1
    vencida = relatorio(m, inicio=0, fim=600, agora=enviada + 31)
    assert vencida["perdidas"] == 1
    assert vencida["ok"] is False
