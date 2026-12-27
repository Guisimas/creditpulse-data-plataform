"""Função de envio dos alertas ao canal (modelo de programação v2 do Python).

- `enviar_alerta`: gatilho do Event Grid, um evento por invocação (CloudEvents 1.0).
- `varrer_envios`: timer a cada minuto; marca reservas presas e alertas que o Event Grid abandonou,
  e mantém uma instância aquecida enquanto o ambiente existe.

A configuração vem dos app settings definidos pelo Terraform. Sem ela, nada é enviado: a carga do
módulo registra `configuracao_ausente` com o nome de cada variável que falta, e toda invocação
falha.
"""

from __future__ import annotations

import os

import azure.functions as func
import psycopg

import discord
import envio
from registro import Log, configurar_logs

configurar_logs()
log = Log()

FALTANDO = envio.faltando(os.environ)
for _nome in FALTANDO:
    log.erro("configuracao_ausente", "variável de configuração ausente: nada será enviado",
             variavel=_nome)

app = func.FunctionApp()


def _conectar() -> psycopg.Connection:
    return psycopg.connect(envio.dsn(os.environ))


def _enviar(corpo):
    return discord.enviar(os.environ["DISCORD_WEBHOOK_URL"], corpo)


def _exigir_configuracao() -> None:
    if FALTANDO:
        raise envio.ConfiguracaoAusente(", ".join(FALTANDO))


def corpo_do_evento(evento) -> dict:
    """A assinatura entrega CloudEvents 1.0 (`func.CloudEvent`, com `type`); o esquema do Event
    Grid (`func.EventGridEvent`, com `event_type`) também é aceito."""
    tipo = getattr(evento, "type", None) or getattr(evento, "event_type", None)
    return {"id": evento.id, "type": tipo, "data": evento.get_json()}


@app.function_name(name="enviar_alerta")
@app.event_grid_trigger(arg_name="evento")
def enviar_alerta(evento: func.EventGridEvent) -> None:
    _exigir_configuracao()
    corpo = corpo_do_evento(evento)
    try:
        envio.processar(corpo, _conectar, _enviar)
    except envio.EventoInvalido as erro:
        # Fora do contrato: reentregar não resolve; registra e encerra com sucesso.
        log.erro("evento_invalido", str(erro), evento_id=corpo["id"], tipo_evento=corpo["type"])


@app.function_name(name="varrer_envios")
@app.timer_trigger(arg_name="timer", schedule="0 * * * * *", run_on_startup=False)
def varrer_envios(timer: func.TimerRequest) -> None:
    _exigir_configuracao()
    envio.varrer(_conectar)
