"""Carga da API: mistura reproduzível pela semente e cálculo do p95 e da disponibilidade."""

from __future__ import annotations

from collections import Counter
from datetime import UTC, datetime

from api import carga

CLIENTES, CONTRATOS, UFS = [1, 2, 3], [10, 20, 30], ["SP", "BA"]


def test_mistura_reproduzivel_pela_semente():
    assert carga.pedidos(7, 500, CLIENTES, CONTRATOS, UFS) \
        == carga.pedidos(7, 500, CLIENTES, CONTRATOS, UFS)
    assert carga.tipos(7, 500) != carga.tipos(8, 500)


def test_proporcoes_da_mistura():
    contagem = Counter(carga.tipos(7, 20_000))
    for nome, peso in carga.MISTURA:
        assert abs(contagem[nome] / 20_000 - peso / 100) < 0.015, nome


def test_pedidos_usam_os_ids_da_amostra_e_metade_da_carteira_filtrada():
    lista = carga.pedidos(7, 4000, CLIENTES, CONTRATOS, UFS)
    risco = {p.caminho for p in lista if p.tipo == "risco"}
    assert risco <= {f"/v1/clientes/{c}/risco" for c in CLIENTES}
    assert {p.rota for p in lista} == set(carga.ROTAS.values())
    carteira = [p for p in lista if p.tipo == "carteira"]
    filtradas = sum(1 for p in carteira if p.params)
    assert abs(filtradas / len(carteira) - 0.5) < 0.06
    assert all(p.params.get("uf", "SP") in UFS for p in carteira)


def _amostras(rota: str, ms: list[float], status: int = 200) -> list[carga.Amostra]:
    return [carga.Amostra(rota, status, x) for x in ms]


def test_p95_e_disponibilidade_sobre_amostras_conhecidas():
    amostras = _amostras("/health", [float(x) for x in range(1, 101)])
    amostras += _amostras("/v1/carteira", [5.0] * 98) + _amostras("/v1/carteira", [9.0], 503)
    amostras += [carga.Amostra("/v1/carteira", 0, 5000.0)]
    r = carga.resumo(amostras)
    saude = r["por_rota"]["/health"]
    assert (saude["p50_ms"], saude["p95_ms"], saude["p99_ms"], saude["max_ms"]) \
        == (50.0, 95.0, 99.0, 100.0)
    assert saude["disponibilidade"] == 1.0
    carteira = r["por_rota"]["/v1/carteira"]
    assert carteira["disponibilidade"] == 0.98  # 503 e sem resposta contam como falha
    assert carteira["codigos"] == {"0": 1, "200": 98, "503": 1}
    assert carteira["p95_ms"] == 5.0  # sem resposta não entra no tempo
    assert r["total"]["qtd"] == 200
    assert r["total"]["disponibilidade"] == 0.99


def test_avaliacao():
    cliente = carga.resumo(_amostras("/health", [10.0] * 100))
    prom = {"/health": 12.0}
    ok = [{"rota": "/v1/carteira", "caso": "sem chave", "status": 401, "ok": True}]
    assert carga.avaliar(cliente, prom, ok) == {"ok": True, "falhas": []}
    lento = carga.resumo(_amostras("/health", [150.0] * 100))
    assert not carga.avaliar(lento, prom, ok)["ok"]
    assert not carga.avaliar(cliente, {"/health": None}, ok)["ok"]
    sem_401 = [{"rota": "/v1/carteira", "caso": "sem chave", "status": 200, "ok": False}]
    assert carga.avaliar(cliente, prom, sem_401)["falhas"] == ["/v1/carteira sem chave: 200"]


def test_percentil():
    assert carga.percentil([], 95) is None
    assert carga.percentil([3.0], 95) == 3.0


def test_evidencia_antiga_nao_e_sobrescrita(tmp_path):
    destino = tmp_path / "api-carga.json"
    destino.write_text("{}")
    novo = carga.caminho_livre(destino, datetime(2026, 12, 25, 8, 0, tzinfo=UTC))
    assert novo.name == "api-carga-20261225T080000.json"
