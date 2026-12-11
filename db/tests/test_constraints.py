"""Cada regra de integridade do `core` recusa o dado inválido e aceita o válido (FR-014, SC-004).

O meta-teste no fim compara o catálogo de casos com o catálogo do Postgres: uma constraint ou
coluna NOT NULL nova sem caso faz a suíte falhar.
"""

from __future__ import annotations

from collections.abc import Iterator
from decimal import Decimal

import psycopg
import pytest

from db.tests.casos_constraints import (
    AUDITORIA,
    CASOS,
    NAO_NULAS,
    Ctx,
    base,
    inserir,
    preparar_ctx,
)


@pytest.fixture
def ctx(banco_migrado: str) -> Iterator[Ctx]:
    """Linhas base numa transação que é desfeita ao fim de cada teste."""
    conn = psycopg.connect(banco_migrado)
    try:
        yield preparar_ctx(conn)
    finally:
        conn.rollback()
        conn.close()


def _tentar(ctx: Ctx, tabela: str, linha: dict) -> None:
    with ctx.conn.transaction():  # savepoint: o erro não derruba a transação do teste
        inserir(ctx.conn, tabela, linha)


# ---------------------------------------------------------------- constraints nomeadas


@pytest.mark.parametrize("caso", CASOS, ids=lambda c: c.id)
def test_banco_recusa_o_invalido(ctx: Ctx, caso):
    with pytest.raises(psycopg.errors.IntegrityError) as erro:
        _tentar(ctx, caso.tabela, caso.linha(ctx, "invalido"))
    assert erro.value.sqlstate.startswith("23")
    assert erro.value.diag.constraint_name == caso.regra


@pytest.mark.parametrize("caso", CASOS, ids=lambda c: c.id)
def test_banco_aceita_o_valido(ctx: Ctx, caso):
    _tentar(ctx, caso.tabela, caso.linha(ctx, "valido"))


# ---------------------------------------------------------------- NOT NULL

COLUNAS_NAO_NULAS = [(t, c) for t, colunas in NAO_NULAS.items() for c in colunas]


@pytest.mark.parametrize("tabela,coluna", COLUNAS_NAO_NULAS, ids=lambda v: str(v))
def test_coluna_obrigatoria_recusa_nulo(ctx: Ctx, tabela, coluna):
    with pytest.raises(psycopg.errors.NotNullViolation) as erro:
        _tentar(ctx, tabela, base(tabela, ctx) | {coluna: None})
    assert erro.value.diag.column_name == coluna


@pytest.mark.parametrize("tabela,coluna", COLUNAS_NAO_NULAS, ids=lambda v: str(v))
def test_coluna_obrigatoria_aceita_valor(ctx: Ctx, tabela, coluna):
    _tentar(ctx, tabela, base(tabela, ctx))


@pytest.mark.parametrize(
    "tabela,coluna", [(t, c) for t, cs in AUDITORIA.items() for c in cs], ids=lambda v: str(v)
)
def test_auditoria_e_preenchida_pelo_banco(ctx: Ctx, tabela, coluna):
    """FR-015: um NULL explícito numa coluna de auditoria vira a hora real do banco."""
    chave = {"cliente": "cliente_id", "contrato": "contrato_id"}[tabela]
    linha = base(tabela, ctx) | {coluna: None}
    with ctx.conn.transaction():
        novo_id = inserir(ctx.conn, tabela, linha, chave)
    valor = ctx.conn.execute(
        f"SELECT {coluna} FROM core.{tabela} WHERE {chave} = %s", (novo_id,)
    ).fetchone()[0]
    assert valor is not None


# ---------------------------------------------------------------- regras fora do banco


def test_taxa_fora_da_faixa_do_produto_e_aceita_pelo_banco(ctx: Ctx):
    """Caso de borda: a faixa do produto é regra entre linhas, validada na aplicação."""
    _tentar(ctx, "contrato", base("contrato", ctx) | {"taxa_juros_mensal": Decimal("0.9999")})


# ---------------------------------------------------------------- cobertura (SC-004)


def test_toda_constraint_do_core_tem_caso(banco_migrado: str):
    with psycopg.connect(banco_migrado) as conn:
        no_banco = {
            nome
            for (nome,) in conn.execute(
                "SELECT conname FROM pg_constraint "
                "WHERE connamespace = 'core'::regnamespace AND contype IN ('p', 'u', 'f', 'c')"
            )
        }
    no_catalogo = {caso.regra for caso in CASOS}
    assert no_banco - no_catalogo == set(), "constraints sem caso de teste"
    assert no_catalogo - no_banco == set(), "casos para constraints que não existem"


def test_toda_coluna_obrigatoria_do_core_tem_caso(banco_migrado: str):
    with psycopg.connect(banco_migrado) as conn:
        no_banco = {
            (tabela, coluna)
            for tabela, coluna in conn.execute(
                "SELECT table_name, column_name FROM information_schema.columns "
                "WHERE table_schema = 'core' AND is_nullable = 'NO' AND is_identity = 'NO'"
            )
        }
    no_catalogo = set(COLUNAS_NAO_NULAS) | {(t, c) for t, cs in AUDITORIA.items() for c in cs}
    assert no_banco == no_catalogo
