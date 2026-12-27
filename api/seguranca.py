"""Chave de acesso: cabeçalho `X-API-Key`, comparada pelo SHA-256 em tempo constante.

A configuração guarda só os hashes (`API_CHAVES_SHA256`), nunca a chave. Sem chave ou com chave
errada: 401 com `WWW-Authenticate: ApiKey` e sem nenhum dado.
"""

from __future__ import annotations

import hashlib
import hmac

from fastapi import Request, Security
from fastapi.security import APIKeyHeader

from api.erros import ErroApi

CABECALHO = "X-API-Key"
esquema = APIKeyHeader(name=CABECALHO, auto_error=False,
                       description="Chave de acesso dos sistemas internos")


def sha256(chave: str) -> str:
    return hashlib.sha256(chave.encode("utf-8")).hexdigest()


def chave_valida(chave: str | None, hashes: frozenset[str]) -> bool:
    if not chave:
        return False
    recebido = sha256(chave)
    valido = False
    for esperado in hashes:  # percorre todos: o tempo não diz qual hash bateu
        valido |= hmac.compare_digest(recebido, esperado)
    return valido


async def exigir_chave(request: Request, chave: str | None = Security(esquema)) -> None:
    if not chave_valida(chave, request.app.state.config.chaves_sha256):
        raise ErroApi(401, "chave de acesso ausente ou inválida",
                      {"WWW-Authenticate": "ApiKey"})
