"""Métricas da API para o Prometheus: histograma de latência, contador por código e estado do banco.

`rota` é o modelo da rota (`/v1/contratos/{contrato_id}`), nunca o id, para não explodir a
cardinalidade.
"""

from __future__ import annotations

import time

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from api.log_json import Log

BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.15, 0.25, 0.5, 1.0)
log = Log()


class Metricas:
    def __init__(self) -> None:
        self.registro = CollectorRegistry()
        self.duracao = Histogram("creditpulse_api_requisicao_segundos",
                                 "Duração das requisições", ["rota", "metodo", "codigo"],
                                 buckets=BUCKETS, registry=self.registro)
        self.requisicoes = Counter("creditpulse_api_requisicoes", "Requisições por código",
                                   ["rota", "codigo"], registry=self.registro)
        self.banco = Gauge("creditpulse_api_banco_disponivel", "Banco serving disponível (0/1)",
                           registry=self.registro)


def _rota(scope: Scope) -> str:
    """Modelo da rota com o prefixo (`/v1/contratos/{contrato_id}`).

    Com roteadores incluídos, a FastAPI guarda o caminho completo no contexto efetivo da rota; o
    `scope["route"]` tem só o caminho relativo ao roteador.
    """
    contexto = (scope.get("fastapi") or {}).get("effective_route_context")
    caminho = getattr(contexto, "path_format", None) or getattr(contexto, "path", None)
    if caminho:
        return caminho
    return getattr(scope.get("route"), "path", None) or "desconhecida"


class MiddlewareMetricas:
    """Mede cada requisição e registra um log JSON sem a chave nem a query."""

    def __init__(self, app: ASGIApp, metricas: Metricas) -> None:
        self.app, self.metricas = app, metricas

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        inicio = time.perf_counter()
        codigo = {"valor": 500}

        async def enviar(mensagem: Message) -> None:
            if mensagem["type"] == "http.response.start":
                codigo["valor"] = mensagem["status"]
            await send(mensagem)

        try:
            await self.app(scope, receive, enviar)
        finally:
            duracao = time.perf_counter() - inicio
            rota, status = _rota(scope), str(codigo["valor"])
            if rota != "/metrics":
                self.metricas.duracao.labels(rota=rota, metodo=scope["method"],
                                             codigo=status).observe(duracao)
                self.metricas.requisicoes.labels(rota=rota, codigo=status).inc()
                log.info("requisicao", rota=rota, metodo=scope["method"], codigo=int(status),
                         duracao_ms=round(duracao * 1000, 2))
