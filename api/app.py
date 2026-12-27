"""API de risco do CreditPulse (v1): `uvicorn api.app:app --host 0.0.0.0 --port 8000`.

Lê o `serving` com o papel `api_reader`. Endpoints de dados em `/v1`, com `X-API-Key`; `/health`,
`/metrics`, `/docs` e `/openapi.json` sem chave.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI
from fastapi.exceptions import RequestValidationError
from starlette.exceptions import HTTPException as StarletteHTTPException

from api import config as config_mod
from api.banco import Banco, BancoIndisponivel
from api.erros import ErroApi, tratar_banco, tratar_erro_api, tratar_http, tratar_validacao
from api.log_json import Log
from api.metricas import Metricas, MiddlewareMetricas
from api.rotas import alertas, carteira, clientes, contratos, saude
from api.seguranca import exigir_chave

log = Log()

DESCRICAO = (
    "Risco de clientes e contratos, carteira agregada e alertas, lidos do banco `serving`. "
    "Dinheiro e percentuais como texto decimal; CPF nunca em claro."
)


def criar(config: config_mod.Config | None = None) -> FastAPI:
    config = config or config_mod.carregar()

    @asynccontextmanager
    async def ciclo(app: FastAPI) -> AsyncIterator[None]:
        await app.state.banco.abrir()
        if not config.chaves_sha256:
            log.aviso("sem_chaves", "API_CHAVES_SHA256 vazio: todo endpoint de dados dá 401")
        log.info("api_pronta", versao=config_mod.VERSAO, qtd_hashes=len(config.chaves_sha256))
        try:
            yield
        finally:
            await app.state.banco.fechar()

    app = FastAPI(title="CreditPulse API", version=config_mod.VERSAO, description=DESCRICAO,
                  lifespan=ciclo)
    app.state.config = config
    app.state.banco = Banco(config.dsn, config.pool_min, config.pool_max)
    app.state.metricas = Metricas()
    app.add_exception_handler(ErroApi, tratar_erro_api)
    app.add_exception_handler(RequestValidationError, tratar_validacao)
    app.add_exception_handler(StarletteHTTPException, tratar_http)
    app.add_exception_handler(BancoIndisponivel, tratar_banco)
    protegido = [Depends(exigir_chave)]
    for modulo in (clientes, contratos, carteira, alertas):
        app.include_router(modulo.rotas, prefix="/v1", dependencies=protegido, tags=["v1"])
    app.include_router(saude.rotas, tags=["operação"])
    app.add_middleware(MiddlewareMetricas, metricas=app.state.metricas)
    return app


def __getattr__(nome: str):
    # `uvicorn api.app:app` cria a aplicação só quando é pedida (os testes usam `criar`).
    if nome == "app":
        global app
        app = criar()
        return app
    raise AttributeError(nome)
