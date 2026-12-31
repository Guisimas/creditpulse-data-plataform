"""Postgres descartável para os testes de banco e do simulador.

Registrado no `conftest.py` da raiz (o pytest só aceita `pytest_plugins` lá), então as fixtures
valem para `db/tests` e `simulator/tests`.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from testcontainers.community.postgres import PostgresContainer

from db.migrar import PASTA_PADRAO, PASTA_SERVING, migrar

SENHA_TESTE = {
    "simulador": "simulador-teste",
    "debezium": "debezium-teste",
    "flink_writer": "flink-teste",
    "api_reader": "api-teste",
    "powerbi_reader": "powerbi-teste",
    "alerta_envio": "alerta-envio-teste",
    "databricks_writer": "databricks-teste",
}


@pytest.fixture(scope="session")
def postgres_servidor() -> Iterator[str]:
    """Um contêiner `postgres:16` por sessão, com replicação lógica ligada; devolve o DSN admin."""
    container = PostgresContainer("postgres:16", driver=None).with_command(
        "postgres -c wal_level=logical -c max_connections=200"
    )
    with container as pg:
        yield make_conninfo(
            host=pg.get_container_host_ip(),
            port=pg.get_exposed_port(5432),
            user=pg.username,
            password=pg.password,
            dbname=pg.dbname,
        )


def trocar_banco(dsn: str, banco: str, **extra: str) -> str:
    partes = conninfo_to_dict(dsn)
    partes.update({"dbname": banco, **extra})
    return make_conninfo(**partes)


def criar_banco(dsn_admin: str) -> str:
    # Nome diferente de `oltp`, para provar que as migrações não dependem do nome do banco.
    nome = f"teste_{uuid.uuid4().hex[:10]}"
    with psycopg.connect(dsn_admin, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(nome)))
    return nome


def apagar_banco(dsn_admin: str, nome: str) -> None:
    with psycopg.connect(dsn_admin, autocommit=True) as conn:
        comando = sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)")
        conn.execute(comando.format(sql.Identifier(nome)))


@pytest.fixture
def banco_vazio(postgres_servidor: str) -> Iterator[str]:
    """Banco novo e vazio por teste; devolve o DSN do administrador."""
    nome = criar_banco(postgres_servidor)
    yield trocar_banco(postgres_servidor, nome)
    apagar_banco(postgres_servidor, nome)


def preparar_papeis(dsn_admin: str) -> None:
    from db.papeis import definir_senhas

    definir_senhas(dsn_admin, {p: SENHA_TESTE[p] for p in ("simulador", "debezium")})


@pytest.fixture(scope="module")
def banco_migrado(postgres_servidor: str) -> Iterator[str]:
    """Banco com todas as migrações aplicadas e os papéis com login; um por módulo de teste."""
    nome = criar_banco(postgres_servidor)
    dsn = trocar_banco(postgres_servidor, nome)
    migrar(dsn, PASTA_PADRAO)
    preparar_papeis(dsn)
    yield dsn
    apagar_banco(postgres_servidor, nome)


def dsn_papel(dsn_admin: str, papel: str) -> str:
    return trocar_banco(
        dsn_admin, conninfo_to_dict(dsn_admin)["dbname"], user=papel, password=SENHA_TESTE[papel]
    )


@pytest.fixture(scope="module")
def banco_serving(postgres_servidor: str) -> Iterator[str]:
    """Banco `serving` com as migrações S### e os papéis de aplicação com login (fases 3 a 6)."""
    from db.papeis import definir_senhas

    nome = criar_banco(postgres_servidor)
    dsn = trocar_banco(postgres_servidor, nome)
    migrar(dsn, PASTA_SERVING)
    definir_senhas(dsn, {
        p: SENHA_TESTE[p] for p in ("flink_writer", "api_reader", "powerbi_reader", "alerta_envio",
                                    "databricks_writer")
    })
    yield dsn
    apagar_banco(postgres_servidor, nome)
