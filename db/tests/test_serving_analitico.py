"""Banco `serving` na fase 6: safra, roll rate, registro da carga diária e o `databricks_writer`."""

from __future__ import annotations

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict

from db.tests.fixtures import SENHA_TESTE, dsn_papel, trocar_banco

RECUSAS = (psycopg.errors.CheckViolation, psycopg.errors.NotNullViolation)

SAFRA = {
    "safra": "2025-04", "modalidade": "pessoal", "mob": 4, "qtd_contratos": 120,
    "saldo_inicial": "150000.00", "over30_pct": "12.5000", "over60_pct": "8.0000",
    "over90_pct": "5.2500", "calculado_em": "2026-12-30T08:00:00Z",
}
ROLL = {
    "mes_referencia": "2025-05", "modalidade": "pessoal", "faixa_origem": "1_30",
    "faixa_destino": "31_60", "qtd_contratos": 12, "saldo": "8000.00", "pct": "25.0000",
    "calculado_em": "2026-12-30T08:00:00Z",
}
CARGA = {
    "execucao_id": "123456", "dia_real": "2026-12-30", "status": "em_andamento",
    "iniciada_em": "2026-12-30T08:00:00Z",
}


def _inserir(conn: psycopg.Connection, tabela: str, linha: dict) -> None:
    conn.execute(
        f"INSERT INTO serving.{tabela} ({', '.join(linha)}) "
        f"VALUES ({', '.join(['%s'] * len(linha))})",
        list(linha.values()),
    )


def test_linhas_validas_sao_aceitas(banco_serving):
    with psycopg.connect(banco_serving) as conn:
        _inserir(conn, "safra_mensal", SAFRA)
        _inserir(conn, "roll_rate_mensal", ROLL)
        _inserir(conn, "roll_rate_mensal", ROLL | {"faixa_destino": "liquidado"})
        _inserir(conn, "roll_rate_mensal", ROLL | {"faixa_destino": "baixado_prejuizo"})
        _inserir(conn, "carga_diaria", CARGA)
        _inserir(conn, "carga_diaria", CARGA | {
            "execucao_id": "2", "status": "concluida", "concluida_em": "2026-12-30T08:10:00Z",
            "data_referencia": "2026-04-30", "contagens": '{"pd_contrato": {"inseridas": 1}}'})
        _inserir(conn, "carga_diaria", CARGA | {"execucao_id": "3", "status": "falhou",
                                                "motivo": "sem_modelo_em_uso"})
        conn.rollback()


def test_safra_com_menos_de_30_contratos_e_aceita(banco_serving):
    # O mínimo é parâmetro da carga (`min_contratos_safra`): baixá-lo não pede migração.
    with psycopg.connect(banco_serving) as conn:
        _inserir(conn, "safra_mensal", SAFRA | {"qtd_contratos": 20})
        conn.rollback()


@pytest.mark.parametrize(
    ("campo", "valor"),
    [
        ("safra", "2025-4"),
        ("safra", None),
        ("modalidade", "imobiliario"),
        ("mob", -1),
        ("qtd_contratos", 0),
        ("saldo_inicial", "0"),
        ("over30_pct", "100.0001"),
        ("over90_pct", "-0.0001"),
        ("over60_pct", "13.0000"),  # over30 >= over60
        ("over90_pct", "8.5000"),  # over60 >= over90
        ("calculado_em", None),
    ],
)
def test_safra_mensal_recusa_valor_invalido(banco_serving, campo, valor):
    with psycopg.connect(banco_serving) as conn, pytest.raises(RECUSAS):
        _inserir(conn, "safra_mensal", SAFRA | {campo: valor})


@pytest.mark.parametrize(
    ("campo", "valor"),
    [
        ("mes_referencia", "maio"),
        ("modalidade", None),
        ("faixa_origem", "baixado"),  # destino de saída não é origem
        ("faixa_origem", "91_mais"),
        ("faixa_destino", "quitado"),
        ("qtd_contratos", 0),
        ("saldo", "-0.01"),
        ("pct", "100.0001"),
        ("pct", "-1"),
        ("calculado_em", None),
    ],
)
def test_roll_rate_mensal_recusa_valor_invalido(banco_serving, campo, valor):
    with psycopg.connect(banco_serving) as conn, pytest.raises(RECUSAS):
        _inserir(conn, "roll_rate_mensal", ROLL | {campo: valor})


@pytest.mark.parametrize(
    "campos",
    [
        {"status": "atrasada"},
        {"dia_real": None},
        {"iniciada_em": None},
        {"status": "concluida", "data_referencia": "2026-04-30"},  # sem concluida_em
        {"status": "concluida", "concluida_em": "2026-12-30T08:10:00Z"},  # sem data
        {"concluida_em": "2026-12-30T08:10:00Z"},  # em andamento com conclusão
        {"status": "concluida", "concluida_em": "2026-12-30T07:59:59Z",
         "data_referencia": "2026-04-30"},  # antes do início
        {"status": "falhou"},  # sem motivo
        {"motivo": "não é falha"},
        {"dia_simulado_inicio": "2026-04-02", "dia_simulado_fim": "2026-04-01"},
        {"dia_simulado_inicio": "2026-04-02"},
    ],
)
def test_carga_diaria_recusa_registro_invalido(banco_serving, campos):
    with psycopg.connect(banco_serving) as conn, pytest.raises(RECUSAS):
        _inserir(conn, "carga_diaria", CARGA | campos)


def test_chaves_primarias(banco_serving):
    with psycopg.connect(banco_serving) as conn:
        _inserir(conn, "safra_mensal", SAFRA | {"safra": "2025-05"})
        with pytest.raises(psycopg.errors.UniqueViolation):
            _inserir(conn, "safra_mensal", SAFRA | {"safra": "2025-05"})
        conn.rollback()
        _inserir(conn, "roll_rate_mensal", ROLL | {"mes_referencia": "2025-06"})
        with pytest.raises(psycopg.errors.UniqueViolation):
            _inserir(conn, "roll_rate_mensal", ROLL | {"mes_referencia": "2025-06"})
        conn.rollback()


def test_tabelas_novas_fora_de_qualquer_publicacao(banco_serving):
    with psycopg.connect(banco_serving) as conn:
        publicadas = conn.execute(
            "SELECT tablename FROM pg_publication_tables WHERE schemaname = 'serving'").fetchall()
    assert publicadas == []


@pytest.fixture(scope="module")
def com_writer(banco_serving):
    from db.papeis import definir_senhas

    definir_senhas(banco_serving, {"databricks_writer": SENHA_TESTE["databricks_writer"]})
    return dsn_papel(banco_serving, "databricks_writer")


def test_databricks_writer_escreve_as_tabelas_do_analitico(com_writer):
    with psycopg.connect(com_writer) as conn:
        _inserir(conn, "safra_mensal", SAFRA | {"safra": "2025-07"})
        conn.execute("UPDATE serving.safra_mensal SET over90_pct = 1 WHERE safra = '2025-07'")
        _inserir(conn, "roll_rate_mensal", ROLL | {"mes_referencia": "2025-07"})
        _inserir(conn, "carga_diaria", CARGA | {"execucao_id": "w1"})
        conn.execute("UPDATE serving.carga_diaria SET status = 'falhou', motivo = 'x' "
                     "WHERE execucao_id = 'w1'")
        _inserir(conn, "pd_contrato", {
            "contrato_id": 7, "data_referencia": "2026-04-30", "pd": "0.1",
            "faixa_risco": "medio", "versao_modelo": "workspace.creditpulse.pd_contrato/1",
            "escorado_em": "2026-12-30T08:00:00Z"})
        conn.execute("DELETE FROM serving.pd_contrato WHERE contrato_id = 7")
        # O recálculo apaga a linha que deixou de existir no grupo.
        conn.execute("DELETE FROM serving.safra_mensal WHERE safra = '2025-07'")
        conn.execute("DELETE FROM serving.roll_rate_mensal WHERE mes_referencia = '2025-07'")
        # Tabela de passagem: temporária, sem `CREATE` no schema.
        conn.execute("CREATE TEMP TABLE _stg_pd_contrato (LIKE serving.pd_contrato) "
                     "ON COMMIT DROP")
        conn.rollback()


@pytest.mark.parametrize(
    "comando",
    [
        "CREATE TABLE serving._stg_x (id INT)",
        "DELETE FROM serving.carga_diaria",
        "SELECT * FROM serving.posicao_contrato",
        "UPDATE serving.posicao_carteira SET qtd_contratos = 0",
        "SELECT * FROM serving.alerta",
        "TRUNCATE serving.pd_contrato",
    ],
)
def test_databricks_writer_sem_acesso_fora_do_contrato(com_writer, comando):
    with psycopg.connect(com_writer) as conn, pytest.raises(psycopg.errors.InsufficientPrivilege):
        conn.execute(comando)


def test_databricks_writer_nao_acessa_o_oltp(banco_migrado, com_writer):
    dsn = trocar_banco(banco_migrado, conninfo_to_dict(banco_migrado)["dbname"],
                       user="databricks_writer", password=SENHA_TESTE["databricks_writer"])
    with psycopg.connect(dsn) as conn, pytest.raises(psycopg.errors.InsufficientPrivilege):
        conn.execute("SELECT count(*) FROM core.contrato")


@pytest.mark.parametrize(
    ("papel", "pode", "nao_pode"),
    [
        ("powerbi_reader", ["safra_mensal", "roll_rate_mensal", "pd_contrato"], ["carga_diaria"]),
        ("api_reader", ["carga_diaria", "pd_contrato"], ["safra_mensal", "roll_rate_mensal"]),
        ("alerta_envio", [], ["safra_mensal", "roll_rate_mensal", "carga_diaria"]),
        ("flink_writer", [], ["safra_mensal", "roll_rate_mensal", "carga_diaria"]),
    ],
)
def test_leitura_das_tabelas_novas_por_papel(banco_serving, papel, pode, nao_pode):
    with psycopg.connect(dsn_papel(banco_serving, papel)) as conn:
        for tabela in pode:
            conn.execute(f"SELECT count(*) FROM serving.{tabela}")
        for tabela in nao_pode:
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                conn.execute(f"SELECT count(*) FROM serving.{tabela}")
            conn.rollback()
    with psycopg.connect(dsn_papel(banco_serving, papel)) as conn:
        for tabela in ("safra_mensal", "roll_rate_mensal", "carga_diaria"):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                conn.execute(f"DELETE FROM serving.{tabela}")
            conn.rollback()
