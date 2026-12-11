"""Preparação para CDC, índices, produtos, triggers e privilégios (FR-015, FR-017, FR-018)."""

from __future__ import annotations

import time

import psycopg
import pytest

from db.tests.casos_constraints import base, inserir, preparar_ctx
from db.tests.fixtures import dsn_papel

TABELAS_CORE = {
    "cliente",
    "produto",
    "proposta",
    "contrato",
    "parcela",
    "pagamento",
    "calendario_operacional",
}


def _um(dsn: str, consulta: str, *params):
    with psycopg.connect(dsn) as conn:
        return conn.execute(consulta, params).fetchall()


def test_publicacao_cobre_exatamente_as_sete_tabelas(banco_migrado):
    linhas = _um(
        banco_migrado,
        "SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname = 'creditpulse_pub'",
    )
    assert {schema for schema, _ in linhas} == {"core"}
    assert {tabela for _, tabela in linhas} == TABELAS_CORE


def test_replica_identity_full_em_contrato_e_parcela(banco_migrado):
    linhas = _um(
        banco_migrado,
        "SELECT relname, relreplident FROM pg_class "
        "WHERE relnamespace = 'core'::regnamespace AND relname IN ('contrato', 'parcela')",
    )
    assert dict(linhas) == {"contrato": "f", "parcela": "f"}


def test_indices_do_cdc_existem(banco_migrado):
    linhas = _um(
        banco_migrado,
        "SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = 'core' "
        "AND indexname IN ('ix_parcela_status_vencimento', 'ix_proposta_cliente_criado_em')",
    )
    definicoes = dict(linhas)
    assert "(status, data_vencimento)" in definicoes["ix_parcela_status_vencimento"]
    assert "(cliente_id, criado_em)" in definicoes["ix_proposta_cliente_criado_em"]


def test_produtos_fixos_carregados(banco_migrado):
    linhas = _um(banco_migrado, "SELECT produto_id, modalidade FROM core.produto ORDER BY 1")
    assert linhas == [(1, "consignado"), (2, "pessoal"), (3, "cartao")]


def test_papel_debezium_so_replicacao_e_leitura(banco_migrado):
    (replicacao,) = _um(
        banco_migrado, "SELECT rolreplication FROM pg_roles WHERE rolname = 'debezium'"
    )[0]
    assert replicacao is True
    dsn = dsn_papel(banco_migrado, "debezium")
    with psycopg.connect(dsn) as conn:
        assert conn.execute("SELECT count(*) FROM core.produto").fetchone()[0] == 3
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("INSERT INTO core.calendario_operacional VALUES ('2000-01-01')")
    for tabela in ("public.migracao_aplicada", "simulador.progresso", "simulador.execucao"):
        with psycopg.connect(dsn) as conn, pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute(f"SELECT 1 FROM {tabela}")


def test_papel_simulador_grava_sem_apagar_nem_ddl(banco_migrado):
    dsn = dsn_papel(banco_migrado, "simulador")
    with psycopg.connect(dsn) as conn:
        conn.execute("INSERT INTO core.calendario_operacional VALUES ('2000-01-02')")
        conn.execute("INSERT INTO simulador.progresso (data_referencia) VALUES ('2000-01-02')")
        conn.rollback()
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("DELETE FROM core.produto")
        conn.rollback()
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("CREATE TABLE core.intrusa (id INT)")


def test_triggers_de_auditoria(banco_migrado):
    with psycopg.connect(banco_migrado) as conn:
        # Tudo numa transação desfeita no fim; `clock_timestamp()` avança mesmo assim.
        ctx = preparar_ctx(conn)
        criado, atualizado = conn.execute(
            "SELECT criado_em, atualizado_em FROM core.cliente WHERE cliente_id = %s",
            (ctx.cliente_id,),
        ).fetchone()
        time.sleep(0.01)
        conn.execute(
            "UPDATE core.cliente SET nome = 'Outro', criado_em = now() - interval '1 day' "
            "WHERE cliente_id = %s",
            (ctx.cliente_id,),
        )
        criado2, atualizado2 = conn.execute(
            "SELECT criado_em, atualizado_em FROM core.cliente WHERE cliente_id = %s",
            (ctx.cliente_id,),
        ).fetchone()
        assert criado2 == criado  # criado_em não muda
        assert atualizado2 > atualizado  # atualizado_em acompanha a alteração

        (antes,) = conn.execute(
            "SELECT atualizado_em FROM core.contrato WHERE contrato_id = %s", (ctx.contrato_id,)
        ).fetchone()
        time.sleep(0.01)
        conn.execute(
            "UPDATE core.contrato SET saldo_devedor = 900 WHERE contrato_id = %s",
            (ctx.contrato_id,),
        )
        (depois,) = conn.execute(
            "SELECT atualizado_em FROM core.contrato WHERE contrato_id = %s", (ctx.contrato_id,)
        ).fetchone()
        assert depois > antes
        conn.rollback()


def test_proposta_exige_criado_em_explicito(banco_migrado):
    """Tempo de negócio: sem DEFAULT, o simulador sempre informa o instante simulado."""
    with psycopg.connect(banco_migrado) as conn:
        ctx = preparar_ctx(conn)
        linha = base("proposta", ctx)
        linha.pop("criado_em")
        with pytest.raises(psycopg.errors.NotNullViolation):
            inserir(conn, "proposta", linha)
        conn.rollback()
