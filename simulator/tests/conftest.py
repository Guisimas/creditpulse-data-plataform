"""Fixtures do simulador sobre o Postgres descartável de `db/tests/fixtures.py`.

As fixtures de banco já vêm do `conftest.py` da raiz (`pytest_plugins`); aqui só há as que
conectam como `simulador` e a configuração reduzida (1.000 clientes, 1.500 contratos, 365 dias).
"""

from __future__ import annotations

import copy
import io
from collections.abc import Iterator
from typing import Any

import psycopg
import pytest

from db.migrar import migrar
from db.tests.fixtures import apagar_banco, criar_banco, dsn_papel, preparar_papeis, trocar_banco
from simulator import historico
from simulator.banco import Banco
from simulator.configuracao import carregar
from simulator.log_json import Log

SEMENTE_TESTE = 4242
REDUZIDA = {"clientes": 1000, "contratos_alvo": 1500}
COLUNAS_AUDITORIA = {"criado_em", "atualizado_em", "fechado_em"}
CHAVES = {
    "cliente": "cliente_id",
    "produto": "produto_id",
    "proposta": "proposta_id",
    "contrato": "contrato_id",
    "parcela": "parcela_id",
    "pagamento": "pagamento_id",
    "calendario_operacional": "data_referencia",
}


def config_reduzida_dict() -> dict[str, Any]:
    cfg = carregar(opcoes={"semente": SEMENTE_TESTE})
    cfg["historico"].update(REDUZIDA)
    return cfg


@pytest.fixture
def config_reduzida() -> dict[str, Any]:
    return copy.deepcopy(config_reduzida_dict())


def toml_reduzido(semente: int = SEMENTE_TESTE) -> str:
    return (
        f"semente = {semente}\n[historico]\n"
        f"clientes = {REDUZIDA['clientes']}\ncontratos_alvo = {REDUZIDA['contratos_alvo']}\n"
    )


def novo_banco_migrado(postgres_servidor: str) -> tuple[str, str]:
    """Banco migrado e vazio; devolve (dsn do administrador, dsn do simulador)."""
    nome = criar_banco(postgres_servidor)
    dsn = trocar_banco(postgres_servidor, nome)
    migrar(dsn)
    preparar_papeis(dsn)
    return dsn, dsn_papel(dsn, "simulador")


@pytest.fixture
def banco_limpo(postgres_servidor: str) -> Iterator[tuple[str, str]]:
    admin, simulador = novo_banco_migrado(postgres_servidor)
    yield admin, simulador
    apagar_banco(postgres_servidor, psycopg.conninfo.conninfo_to_dict(admin)["dbname"])


def carregar_reduzida(dsn_simulador: str, **kwargs: Any) -> dict[str, Any]:
    banco = Banco(dsn_simulador, Log(kwargs.pop("saida", None)), espera_inicial_s=0.05)
    try:
        return historico.executar(config_reduzida_dict(), banco, banco.log, **kwargs)
    finally:
        banco.fechar()


@pytest.fixture(scope="session")
def carga_reduzida(postgres_servidor: str) -> Iterator[str]:
    """Histórico reduzido carregado uma vez por sessão; devolve o DSN do administrador."""
    admin, simulador = novo_banco_migrado(postgres_servidor)
    carregar_reduzida(simulador, saida=io.StringIO())
    yield admin
    apagar_banco(postgres_servidor, psycopg.conninfo.conninfo_to_dict(admin)["dbname"])


def fotografia(dsn: str) -> dict[str, tuple[int, str]]:
    """Contagem e hash do conteúdo de cada tabela do `core`, sem as colunas de auditoria."""
    resultado = {}
    with psycopg.connect(dsn) as conn:
        for tabela, chave in CHAVES.items():
            colunas = [
                c
                for (c,) in conn.execute(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE table_schema = 'core' AND table_name = %s ORDER BY ordinal_position",
                    (tabela,),
                )
                if c not in COLUNAS_AUDITORIA
            ]
            linha = ", ".join(colunas)
            resultado[tabela] = conn.execute(
                f"SELECT count(*), coalesce(md5(string_agg(row({linha})::text, '|' "
                f"ORDER BY {chave})), '') FROM core.{tabela}"
            ).fetchone()
        resultado["soma_saldo_devedor"] = conn.execute(
            "SELECT sum(saldo_devedor) FROM core.contrato"
        ).fetchone()
    return resultado
