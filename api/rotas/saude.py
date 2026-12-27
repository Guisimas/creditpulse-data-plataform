"""`GET /health` e `GET /metrics`, sem chave."""

from __future__ import annotations

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from api.config import VERSAO
from api.modelos import Saude

rotas = APIRouter()


@rotas.get("/health", response_model=Saude,
           responses={503: {"model": Saude, "description": "Banco serving fora"}},
           summary="Saúde da API e do banco")
async def saude(request: Request) -> JSONResponse:
    ok = await request.app.state.banco.verificar()
    request.app.state.metricas.banco.set(1 if ok else 0)
    corpo = {"status": "ok" if ok else "degradado", "banco": "ok" if ok else "fora",
             "versao": VERSAO}
    return JSONResponse(corpo, status_code=200 if ok else 503)


@rotas.get("/metrics", include_in_schema=False)
async def metricas(request: Request) -> Response:
    estado = request.app.state
    estado.metricas.banco.set(1 if estado.banco.disponivel else 0)
    return Response(generate_latest(estado.metricas.registro), media_type=CONTENT_TYPE_LATEST)
