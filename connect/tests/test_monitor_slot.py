"""Monitor do slot: limites, métricas e /health (data-model.md, seção 3.3; research C7)."""

from __future__ import annotations

import io
import json
import threading
import urllib.error
import urllib.request

import pytest

from connect import log_json, monitor_slot
from connect import slot as slot_mod
from connect.monitor_slot import Monitor, servidor
from connect.slot import MIB, EstadoSlot, classificar


@pytest.mark.parametrize(
    ("retido", "nivel"),
    [(0, "ok"), (768 * MIB - 1, "ok"), (768 * MIB, "aviso"), (1024 * MIB, "aviso"),
     (1024 * MIB + 1, "erro")],
)
def test_limites(retido, nivel):
    assert classificar(retido) == nivel


@pytest.fixture
def logs(monkeypatch):
    saida = io.StringIO()
    monkeypatch.setattr(monitor_slot, "log", log_json.Log("connect", saida))
    return saida


def _eventos(saida: io.StringIO) -> list[str]:
    return [json.loads(linha)["evento"] for linha in saida.getvalue().splitlines()]


def test_metricas_e_aviso(logs):
    m = Monitor("dsn")
    assert m.registrar(EstadoSlot(existe=True, ativo=False, retido_bytes=800 * MIB)) == "aviso"
    texto = m.metricas().decode()
    valor = next(linha.split()[1] for linha in texto.splitlines()
                 if linha.startswith("creditpulse_slot_retido_bytes "))
    assert float(valor) == 800 * MIB
    assert "creditpulse_slot_ativo 0.0" in texto
    assert "creditpulse_slot_existe 1.0" in texto
    assert _eventos(logs) == ["slot_medido", "slot_perto_do_limite"]


def test_slot_medido_traz_a_posicao_confirmada(logs):
    Monitor("dsn").registrar(EstadoSlot(existe=True, ativo=True, retido_bytes=1,
                                        confirmed_flush_lsn="0/ABC"))
    evento = json.loads(logs.getvalue().splitlines()[0])
    assert evento["confirmed_flush_lsn"] == "0/ABC"


def test_erro_acima_de_1_gib(logs):
    Monitor("dsn").registrar(EstadoSlot(existe=True, ativo=True, retido_bytes=2 * 1024 * MIB))
    assert _eventos(logs)[-1] == "slot_acima_do_limite"


def test_slot_inexistente(logs):
    m = Monitor("dsn")
    assert m.registrar(EstadoSlot(existe=False)) == "ok"
    assert "creditpulse_slot_existe 0.0" in m.metricas().decode()


def test_falha_de_medicao_derruba_o_health(logs, monkeypatch):
    def falha(dsn):
        raise OSError("sem rede")

    monkeypatch.setattr(slot_mod, "medir", falha)
    m = Monitor("dsn")
    m.medir_uma_vez()
    assert m.saudavel is False
    assert _eventos(logs) == ["slot_medicao_falhou"]


def test_http_health_e_metrics(logs, monkeypatch):
    monkeypatch.setattr(slot_mod, "medir", lambda dsn: EstadoSlot(existe=True, ativo=True))
    m = Monitor("dsn")
    http = servidor(m, 0)
    porta = http.server_address[1]
    threading.Thread(target=http.serve_forever, daemon=True).start()
    try:
        with pytest.raises(urllib.error.HTTPError) as erro:
            urllib.request.urlopen(f"http://127.0.0.1:{porta}/health", timeout=5)
        assert erro.value.code == 503
        m.medir_uma_vez()
        with urllib.request.urlopen(f"http://127.0.0.1:{porta}/health", timeout=5) as r:
            assert r.read() == b"ok"
        with urllib.request.urlopen(f"http://127.0.0.1:{porta}/metrics", timeout=5) as r:
            assert b"creditpulse_slot_ativo 1.0" in r.read()
    finally:
        http.shutdown()
