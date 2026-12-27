"""Ponto de entrada da Function: registro das funções e configuração ausente."""

from __future__ import annotations

import importlib
import json
import logging
import sys

import azure.functions as func
import pytest

import envio


def _carregar(monkeypatch, ambiente: dict[str, str]):
    for nome in envio.OBRIGATORIAS:
        monkeypatch.delenv(nome, raising=False)
    for nome, valor in ambiente.items():
        monkeypatch.setenv(nome, valor)
    sys.modules.pop("function_app", None)
    return importlib.import_module("function_app")


COMPLETO = {"DISCORD_WEBHOOK_URL": "https://discord.com/api/webhooks/1/x", "PG_HOST": "h",
            "PG_BANCO_SERVING": "serving", "PG_ALERTA_ENVIO_USUARIO": "alerta_envio",
            "PG_ALERTA_ENVIO_SENHA": "s"}


def test_registra_as_duas_funcoes(monkeypatch):
    modulo = _carregar(monkeypatch, COMPLETO)
    nomes = {f.get_function_name() for f in modulo.app.get_functions()}
    assert nomes == {"enviar_alerta", "varrer_envios"}
    assert modulo.FALTANDO == []


def test_configuracao_ausente_registra_e_falha_toda_invocacao(monkeypatch, caplog):
    caplog.set_level(logging.ERROR, logger="creditpulse.alertas")
    sem = {k: v for k, v in COMPLETO.items() if k != "DISCORD_WEBHOOK_URL"}
    modulo = _carregar(monkeypatch, sem)
    eventos = [json.loads(r.getMessage()) for r in caplog.records
               if r.name == "creditpulse.alertas"]
    assert [(e["evento"], e["variavel"]) for e in eventos] \
        == [("configuracao_ausente", "DISCORD_WEBHOOK_URL")]
    with pytest.raises(envio.ConfiguracaoAusente):
        modulo._exigir_configuracao()


def test_corpo_de_cloudevent_e_de_evento_do_event_grid(monkeypatch):
    modulo = _carregar(monkeypatch, COMPLETO)
    dados = {"alerta_id": "0b7d6a52-5f3c-5d1e-9a40-2a8e5f0d1b37", "reenvio": False}
    nuvem = func.CloudEvent(id="1", source="/creditpulse/alert-relay",
                            type=envio.TIPO_ALERTA, specversion="1.0", data=dados)
    grade = func.EventGridEvent(id="2", data=dados, topic="t", subject="s",
                                event_type=envio.TIPO_ALERTA, event_time=None, data_version="1")
    assert modulo.corpo_do_evento(nuvem) == {"id": "1", "type": envio.TIPO_ALERTA, "data": dados}
    assert modulo.corpo_do_evento(grade)["type"] == envio.TIPO_ALERTA
