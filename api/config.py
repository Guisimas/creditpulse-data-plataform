"""Configuração da API, lida do ambiente (o compose passa as variáveis do `.env`)."""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass

from psycopg.conninfo import make_conninfo

VERSAO = "0.1.0"
HOSTS_LOCAIS = {"localhost", "127.0.0.1", "::1"}
_HASH = re.compile(r"^[0-9a-f]{64}$")


class ConfiguracaoInvalida(ValueError):
    pass


@dataclass(frozen=True)
class Config:
    dsn: str
    chaves_sha256: frozenset[str]
    pool_min: int = 2
    pool_max: int = 10


def chaves(valor: str | None) -> frozenset[str]:
    """`API_CHAVES_SHA256`: hashes SHA-256 em hexadecimal, separados por vírgula."""
    hashes = {h.strip().lower() for h in (valor or "").split(",") if h.strip()}
    invalidos = [h for h in hashes if not _HASH.match(h)]
    if invalidos:
        raise ConfiguracaoInvalida("API_CHAVES_SHA256 tem valor que não é um SHA-256 hexadecimal")
    return frozenset(hashes)


def dsn(ambiente: Mapping[str, str]) -> str:
    """Papel `api_reader` no `serving`. Fora da máquina local, TLS com validação do certificado
    (nome e cadeia) pelas raízes do sistema; `PG_SSLMODE` só sobrescreve em testes."""
    host = ambiente.get("PG_HOST")
    senha = ambiente.get("PG_API_SENHA")
    if not host or not senha:
        raise ConfiguracaoInvalida("PG_HOST e PG_API_SENHA são obrigatórias")
    sslmode = ambiente.get("PG_SSLMODE") or ("prefer" if host in HOSTS_LOCAIS else "verify-full")
    partes = {
        "host": host, "port": ambiente.get("PG_PORTA", "5432"),
        "dbname": ambiente.get("PG_BANCO_SERVING", "serving"), "user": "api_reader",
        "password": senha, "sslmode": sslmode, "application_name": "creditpulse-api",
        "connect_timeout": "5",
    }
    if sslmode == "verify-full":
        partes["sslrootcert"] = ambiente.get("PG_SSLROOTCERT") or "system"
    return make_conninfo(**partes)


def carregar(ambiente: Mapping[str, str] | None = None) -> Config:
    ambiente = ambiente if ambiente is not None else os.environ
    return Config(dsn=dsn(ambiente), chaves_sha256=chaves(ambiente.get("API_CHAVES_SHA256")))
