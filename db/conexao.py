"""Monta as conexões dos bancos `oltp` e `serving` a partir do `.env` (gerado por `make env`)."""

from __future__ import annotations

import os
from collections.abc import Mapping
from pathlib import Path

from psycopg.conninfo import make_conninfo

RAIZ = Path(__file__).resolve().parent.parent
HOSTS_LOCAIS = {"localhost", "127.0.0.1", "::1"}


class PreCondicao(Exception):
    """Configuração ausente: o operador precisa rodar `make env` (saída 2)."""


def ler_env(caminho: Path | None = None) -> dict[str, str]:
    """Variáveis do processo, completadas pelo `.env` da raiz (o processo tem prioridade)."""
    caminho = caminho or RAIZ / ".env"
    valores: dict[str, str] = {}
    if caminho.exists():
        for linha in caminho.read_text(encoding="utf-8").splitlines():
            linha = linha.strip()
            if linha and not linha.startswith("#") and "=" in linha:
                chave, valor = linha.split("=", 1)
                valores[chave.strip()] = valor.strip()
    valores.update({k: v for k, v in os.environ.items() if k.startswith(("PG_", "SIM_"))})
    return valores


def _dsn(
    valores: Mapping[str, str], usuario: str, senha_chave: str, banco: str = "oltp"
) -> str:
    host = valores.get("PG_HOST")
    senha = valores.get(senha_chave)
    if not host or not senha:
        raise PreCondicao(f"PG_HOST e {senha_chave} ausentes: rode `make env`")
    return make_conninfo(
        host=host,
        port=valores.get("PG_PORTA", "5432"),
        dbname=(
            valores.get("PG_BANCO_SERVING", "serving")
            if banco == "serving"
            else valores.get("PG_BANCO_OLTP", "oltp")
        ),
        user=usuario,
        password=senha,
        # Fora da máquina local o TLS é obrigatório; PG_SSLMODE só sobrescreve em testes.
        sslmode=valores.get("PG_SSLMODE") or ("prefer" if host in HOSTS_LOCAIS else "require"),
        application_name="creditpulse",
        connect_timeout="15",
    )


def dsn_admin(valores: Mapping[str, str] | None = None) -> str:
    valores = valores if valores is not None else ler_env()
    return _dsn(valores, valores.get("PG_ADMIN_USUARIO", "cpadmin"), "PG_ADMIN_SENHA")


def dsn_simulador(valores: Mapping[str, str] | None = None) -> str:
    valores = valores if valores is not None else ler_env()
    return _dsn(valores, "simulador", "PG_SIMULADOR_SENHA")


def dsn_debezium(valores: Mapping[str, str] | None = None) -> str:
    """Papel de captura: lê o `core`, mede e remove o slot (fase 2)."""
    valores = valores if valores is not None else ler_env()
    return _dsn(valores, "debezium", "PG_DEBEZIUM_SENHA")


def dsn_admin_serving(valores: Mapping[str, str] | None = None) -> str:
    """Administrador no banco `serving`: migrações S### e leituras de conferência (fase 3)."""
    valores = valores if valores is not None else ler_env()
    return _dsn(valores, valores.get("PG_ADMIN_USUARIO", "cpadmin"), "PG_ADMIN_SENHA", "serving")


def dsn_flink(valores: Mapping[str, str] | None = None) -> str:
    """Papel `flink_writer` no banco `serving` (fase 3): o único que grava o serving."""
    valores = valores if valores is not None else ler_env()
    return _dsn(valores, "flink_writer", "PG_FLINK_SENHA", "serving")


def dsn_powerbi(valores: Mapping[str, str] | None = None) -> str:
    """Papel `powerbi_reader` no banco `serving` (fase 4): leitura do painel e da referência."""
    valores = valores if valores is not None else ler_env()
    return _dsn(valores, "powerbi_reader", "PG_POWERBI_SENHA", "serving")


def dsn_api(valores: Mapping[str, str] | None = None) -> str:
    """Papel `api_reader` no banco `serving` (fase 4): leitura da API."""
    valores = valores if valores is not None else ler_env()
    return _dsn(valores, "api_reader", "PG_API_SENHA", "serving")
