"""Erros da API num formato único: `{"erro": {"codigo", "mensagem"}}`."""

from __future__ import annotations

from fastapi import Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from api.banco import BancoIndisponivel

CODIGOS = {401: "nao_autorizado", 404: "nao_encontrado", 422: "parametro_invalido",
           503: "banco_indisponivel"}


class ErroApi(Exception):
    def __init__(self, status: int, mensagem: str, cabecalhos: dict[str, str] | None = None):
        super().__init__(mensagem)
        self.status, self.mensagem, self.cabecalhos = status, mensagem, cabecalhos or {}


def resposta(status: int, mensagem: str, cabecalhos: dict[str, str] | None = None) -> JSONResponse:
    codigo = CODIGOS.get(status, "erro")
    return JSONResponse({"erro": {"codigo": codigo, "mensagem": mensagem}}, status_code=status,
                        headers=cabecalhos)


async def tratar_erro_api(_: Request, erro: ErroApi) -> JSONResponse:
    return resposta(erro.status, erro.mensagem, erro.cabecalhos)


async def tratar_validacao(_: Request, erro: RequestValidationError) -> JSONResponse:
    partes = []
    for item in erro.errors():
        local = ".".join(str(x) for x in item.get("loc", ()) if x not in ("query", "path"))
        partes.append(f"{local}: {item.get('msg')}")
    return resposta(422, "; ".join(partes) or "parâmetro inválido")


async def tratar_http(_: Request, erro: StarletteHTTPException) -> JSONResponse:
    status = erro.status_code
    mensagem = "rota não encontrada" if status == 404 else str(erro.detail)
    return resposta(status, mensagem)


async def tratar_banco(_: Request, __: BancoIndisponivel) -> JSONResponse:
    return resposta(503, "o banco serving não respondeu")


# Respostas de erro documentadas no OpenAPI.
MODELO_ERRO = {"type": "object", "required": ["erro"], "properties": {"erro": {
    "type": "object", "required": ["codigo", "mensagem"],
    "properties": {"codigo": {"type": "string"}, "mensagem": {"type": "string"}}}}}
