"""Publicação dos eventos no tópico do Event Grid (CloudEvents 1.0).

O evento só identifica o que enviar; a Function lê o resto do `serving`. A publicação espera a
resposta do Event Grid. Em falha, tenta de novo com espera crescente (até `espera_max_s`) enquanto
o relay estiver ativo; quem chama só confirma o offset depois do retorno.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from typing import Any

from alert_relay.buffer import Evento, EventoAlerta, EventoResumo
from alert_relay.log_json import Log

FONTE = "/creditpulse/alert-relay"
TIPO_ALERTA = "br.creditpulse.alerta.v1"
TIPO_RESUMO = "br.creditpulse.alerta.resumo.v1"

log = Log()

Enviar = Callable[[Sequence[dict[str, Any]]], None]


def _iso(momento: Any) -> str:
    if isinstance(momento, datetime):
        if momento.tzinfo is None:
            momento = momento.replace(tzinfo=UTC)
        return momento.astimezone(UTC).isoformat().replace("+00:00", "Z")
    return str(momento)


def cloud_event(evento: Evento, reenvio: bool = False,
                incluir_incertos: bool = False) -> dict[str, Any]:
    """O evento no formato do contrato (um dicionário CloudEvents 1.0)."""
    if isinstance(evento, EventoAlerta):
        valor = evento.lido.valor
        dados: dict[str, Any] = {"alerta_id": evento.lido.alerta_id, "tipo": evento.lido.tipo,
                                 "reenvio": reenvio}
        corpo = {"type": TIPO_ALERTA, "id": evento.lido.alerta_id,
                 "time": _iso(valor["detectado_em"])}
    else:
        dados = {"data_referencia": evento.data_referencia.isoformat(),
                 "alerta_ids": list(evento.alerta_ids), "reenvio": reenvio}
        corpo = {"type": TIPO_RESUMO, "id": evento.id, "time": _iso(evento.detectado_em)}
    if incluir_incertos:
        dados["incluir_incertos"] = True
    return {"specversion": "1.0", "source": FONTE, "datacontenttype": "application/json",
            **corpo, "data": dados}


def _rotulo(evento: Evento) -> dict[str, Any]:
    if isinstance(evento, EventoAlerta):
        return {"alerta_id": evento.lido.alerta_id, "tipo": evento.lido.tipo}
    return {"resumo": {"data_referencia": evento.data_referencia.isoformat(),
                       "qtd": len(evento.alerta_ids)}, "evento_id": evento.id}


class Publicador:
    def __init__(
        self,
        enviar: Enviar,
        *,
        espera_inicial_s: float = 1,
        espera_max_s: float = 30,
        dormir: Callable[[float], None] = time.sleep,
        ativo: Callable[[], bool] = lambda: True,
        ao_publicar: Callable[[str], None] = lambda tipo: None,
        ao_falhar: Callable[[], None] = lambda: None,
    ) -> None:
        self._enviar = enviar
        self.espera_inicial_s = espera_inicial_s
        self.espera_max_s = espera_max_s
        self._dormir = dormir
        self._ativo = ativo
        self._ao_publicar = ao_publicar
        self._ao_falhar = ao_falhar

    def publicar(self, evento: Evento, reenvio: bool = False,
                 incluir_incertos: bool = False) -> bool:
        """Publica e espera a confirmação; devolve False só se o relay parou antes."""
        corpo = cloud_event(evento, reenvio, incluir_incertos)
        rotulo = _rotulo(evento)
        espera = self.espera_inicial_s
        tentativa = 0
        while True:
            tentativa += 1
            try:
                self._enviar([corpo])
            except Exception as erro:  # noqa: BLE001 - qualquer falha do Event Grid é repetida
                self._ao_falhar()
                log.erro("falha_publicacao", f"{type(erro).__name__}: {erro}"[:300],
                         tentativa=tentativa, espera_s=espera, **rotulo)
                if not self._ativo():
                    return False
                self._dormir(espera)
                espera = min(espera * 2, self.espera_max_s)
                continue
            tipo = "alerta" if isinstance(evento, EventoAlerta) else "resumo"
            self._ao_publicar(tipo)
            nome = "alerta_publicado" if isinstance(evento, EventoAlerta) else "resumo_publicado"
            log.info(nome, tentativas=tentativa, reenvio=reenvio, **rotulo)
            return True


def cliente_event_grid(endpoint: str, tenant_id: str, client_id: str,
                       client_secret: str) -> Enviar:
    """Envio real: `EventGridPublisherClient` autenticado pela identidade do relay."""
    from azure.core.messaging import CloudEvent
    from azure.eventgrid import EventGridPublisherClient
    from azure.identity import ClientSecretCredential

    credencial = ClientSecretCredential(tenant_id, client_id, client_secret)
    cliente = EventGridPublisherClient(endpoint, credencial)

    def enviar(corpos: Sequence[dict[str, Any]]) -> None:
        eventos = [
            CloudEvent(
                source=c["source"], type=c["type"], data=c["data"], id=c["id"],
                time=datetime.fromisoformat(c["time"].replace("Z", "+00:00")),
                datacontenttype=c["datacontenttype"],
            )
            for c in corpos
        ]
        cliente.send(eventos)

    return enviar


def resumo_de(data_referencia, alerta_ids: Sequence[str], detectado_em) -> EventoResumo:
    """Evento de resumo montado fora do buffer (reenvio por comando)."""
    return EventoResumo(data_referencia, tuple(alerta_ids), detectado_em, "reenvio")
