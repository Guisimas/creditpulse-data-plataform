"""Banco `serving`: constraints, `atualizado_em`, visões de entrada e papel `flink_writer`. Fase 3.
"""

from __future__ import annotations

import time
import uuid

import psycopg
import pytest

from db.tests.fixtures import dsn_papel

POSICAO = {
    "contrato_id": 1, "cliente_id": 10, "modalidade": "pessoal", "uf": "BA", "safra": "2026-01",
    "saldo_devedor": "1000.00", "dias_atraso": 0, "faixa_atraso": "em_dia",
    "provisao_estimada": "5.00", "status": "ativo", "data_referencia": "2026-02-01", "lsn": 99,
}
CARTEIRA = {
    "modalidade": "pessoal", "uf": "BA", "qtd_contratos": 2, "saldo_total": "300.00",
    "saldo_em_dia": "100.00", "saldo_1_30": "100.00", "saldo_31_60": "100.00",
    "saldo_61_90": "0.00", "saldo_mais_90": "0.00", "over30_pct": "0.3333", "over90_pct": "0",
    "provisao_total": "13.50",
}
ALERTA = {
    "tipo": "VELOCITY_CHECK", "severidade": "ATENCAO", "entidade_tipo": "cpf",
    "entidade_id": "***.456.789-**", "descricao": "5 propostas em 10 min",
    "metricas": '{"qtd_propostas": "5"}', "versao_regra": "velocity-v1",
    "janela_inicio": "2026-03-01T10:00:00Z", "janela_fim": "2026-03-01T10:10:00Z",
    "detectado_em": "2026-03-01T10:10:00Z",
}
TRANSICAO = {
    "contrato_id": 1, "cliente_id": 10, "modalidade": "pessoal", "uf": "BA", "safra": "2026-01",
    "faixa_anterior": "1_30", "faixa_nova": "31_60", "dias_atraso": 31,
    "saldo_devedor": "900.00", "data_referencia": "2026-03-01",
    "processado_em": "2026-03-01T10:00:00Z",
}


def _inserir(conn: psycopg.Connection, tabela: str, linha: dict) -> None:
    colunas = ", ".join(linha)
    marcas = ", ".join(["%s"] * len(linha))
    conn.execute(f"INSERT INTO serving.{tabela} ({colunas}) VALUES ({marcas})",
                 list(linha.values()))


def _recusa(dsn: str, tabela: str, linha: dict) -> None:
    with psycopg.connect(dsn) as conn, pytest.raises(
        (psycopg.errors.CheckViolation, psycopg.errors.NotNullViolation)
    ):
        _inserir(conn, tabela, linha)


@pytest.mark.parametrize(
    ("tabela", "base", "campo", "valor"),
    [
        ("parametro_provisao", {"faixa": "em_dia", "percentual": "0.1"}, "faixa", "90_mais"),
        ("parametro_provisao", {"faixa": "em_dia", "percentual": "0.1"}, "percentual", "1.5"),
        ("posicao_contrato", POSICAO, "modalidade", "imobiliario"),
        ("posicao_contrato", POSICAO, "faixa_atraso", "1-30"),
        ("posicao_contrato", POSICAO, "status", "cancelado"),
        ("posicao_contrato", POSICAO, "saldo_devedor", "-0.01"),
        ("posicao_contrato", POSICAO, "dias_atraso", -1),
        ("posicao_contrato", POSICAO, "provisao_estimada", "-1"),
        ("posicao_contrato", POSICAO, "safra", "2026/01"),
        ("posicao_contrato", POSICAO, "uf", None),
        ("posicao_carteira", CARTEIRA, "qtd_contratos", -1),
        ("posicao_carteira", CARTEIRA, "saldo_total", "-1"),
        ("posicao_carteira", CARTEIRA, "saldo_em_dia", "101.00"),  # faixas ≠ saldo_total
        ("alerta", ALERTA, "tipo", "OUTRO"),
        ("alerta", ALERTA, "severidade", "ALTA"),
        ("alerta", ALERTA, "entidade_tipo", "cliente"),
        ("alerta", ALERTA, "entidade_id", "12345678901"),  # CPF em claro
        ("alerta", ALERTA, "entidade_id", "eaca0543-9f2a-4aa6-902c-736255608753 12345678901"),
        ("alerta", ALERTA, "entidade_id", "4aa6-902c-736255608753"),  # não é um UUID completo
        ("alerta", ALERTA, "descricao", None),
    ],
)
def test_constraints_recusam_dado_invalido(banco_serving, tabela, base, campo, valor):
    linha = dict(base) | {campo: valor}
    if tabela == "alerta":
        linha["alerta_id"] = str(uuid.uuid4())
    if tabela == "posicao_contrato":
        linha["contrato_id"] = 1000 + abs(hash(campo)) % 1000
    _recusa(banco_serving, tabela, linha)


def test_parametros_de_provisao_de_exemplo(banco_serving):
    with psycopg.connect(banco_serving) as conn:
        linhas = dict(conn.execute(
            "SELECT faixa, percentual::TEXT FROM serving.parametro_provisao").fetchall())
    assert linhas == {"em_dia": "0.0050", "1_30": "0.0300", "31_60": "0.1000",
                      "61_90": "0.3000", "mais_90": "1.0000"}


def test_atualizado_em_vem_do_banco_na_insercao_e_no_update(banco_serving):
    linha = dict(POSICAO) | {"contrato_id": 7}
    with psycopg.connect(banco_serving, autocommit=True) as conn:
        _inserir(conn, "posicao_contrato", linha)
        (antes,) = conn.execute(
            "SELECT atualizado_em FROM serving.posicao_contrato WHERE contrato_id = 7"
        ).fetchone()
        assert antes is not None
        time.sleep(0.05)
        conn.execute("UPDATE serving.posicao_contrato SET dias_atraso = 3, "
                     "atualizado_em = '2000-01-01' WHERE contrato_id = 7")
        (depois,) = conn.execute(
            "SELECT atualizado_em FROM serving.posicao_contrato WHERE contrato_id = 7"
        ).fetchone()
    assert depois > antes  # o gatilho ignora o valor enviado


def test_visao_de_alertas_ignora_repetido_e_preserva_status_envio(banco_serving):
    alerta_id = str(uuid.uuid4())
    linha = dict(ALERTA) | {"alerta_id": alerta_id}
    dsn = dsn_papel(banco_serving, "flink_writer")
    with psycopg.connect(dsn, autocommit=True) as conn:
        _inserir(conn, "alerta_entrada", linha)
    with psycopg.connect(banco_serving, autocommit=True) as conn:
        conn.execute("UPDATE serving.alerta SET status_envio = 'enviado', enviado_em = now(), "
                     "mensagem_id = '1' WHERE alerta_id = %s", (alerta_id,))
    with psycopg.connect(dsn, autocommit=True) as conn:
        _inserir(conn, "alerta_entrada", linha | {"descricao": "repetido"})
    with psycopg.connect(banco_serving) as conn:
        linhas = conn.execute(
            "SELECT status_envio, descricao, metricas->>'qtd_propostas' FROM serving.alerta "
            "WHERE alerta_id = %s", (alerta_id,)).fetchall()
    assert linhas == [("enviado", "5 propostas em 10 min", "5")]


def test_visao_de_transicoes_ignora_repetido(banco_serving):
    evento_id = str(uuid.uuid4())
    linha = dict(TRANSICAO) | {"evento_id": evento_id}
    dsn = dsn_papel(banco_serving, "flink_writer")
    with psycopg.connect(dsn, autocommit=True) as conn:
        _inserir(conn, "transicao_entrada", linha)
        _inserir(conn, "transicao_entrada", linha)
    with psycopg.connect(banco_serving) as conn:
        (total,) = conn.execute(
            "SELECT count(*) FROM serving.transicao_faixa WHERE evento_id = %s", (evento_id,)
        ).fetchone()
    assert total == 1


def test_flink_writer_grava_upsert_e_apaga_nas_tabelas_dele(banco_serving):
    dsn = dsn_papel(banco_serving, "flink_writer")
    linha = dict(POSICAO) | {"contrato_id": 55}
    with psycopg.connect(dsn, autocommit=True) as conn:
        _inserir(conn, "posicao_contrato", linha)
        conn.execute("INSERT INTO serving.posicao_contrato (contrato_id, cliente_id, modalidade, "
                     "uf, safra, saldo_devedor, dias_atraso, faixa_atraso, provisao_estimada, "
                     "status, data_referencia, lsn) VALUES (55, 10, 'pessoal', 'BA', '2026-01', 0, "
                     "0, 'em_dia', 0, 'liquidado', '2026-02-02', 100) ON CONFLICT (contrato_id) "
                     "DO UPDATE SET status = EXCLUDED.status")
        _inserir(conn, "posicao_carteira", CARTEIRA)
        conn.execute("DELETE FROM serving.posicao_carteira WHERE modalidade = 'pessoal'")
        assert conn.execute("SELECT count(*) FROM serving.parametro_provisao").fetchone()[0] == 5


@pytest.mark.parametrize(
    "comando",
    [
        "UPDATE serving.alerta SET status_envio = 'enviado'",
        "SELECT * FROM serving.alerta",
        "INSERT INTO serving.alerta (alerta_id) VALUES (gen_random_uuid())",
        "DELETE FROM serving.transicao_faixa",
        "UPDATE serving.parametro_provisao SET percentual = 0",
    ],
)
def test_flink_writer_nao_tem_acesso_fora_do_contrato(banco_serving, comando):
    dsn = dsn_papel(banco_serving, "flink_writer")
    with psycopg.connect(dsn) as conn, pytest.raises(psycopg.errors.InsufficientPrivilege):
        conn.execute(comando)


def test_flink_writer_nao_acessa_o_oltp(banco_migrado, banco_serving):
    from psycopg.conninfo import conninfo_to_dict

    from db.tests.fixtures import SENHA_TESTE, trocar_banco

    dsn = trocar_banco(banco_migrado, conninfo_to_dict(banco_migrado)["dbname"],
                       user="flink_writer", password=SENHA_TESTE["flink_writer"])
    with psycopg.connect(dsn) as conn, pytest.raises(psycopg.errors.InsufficientPrivilege):
        conn.execute("SELECT count(*) FROM core.contrato")


def test_aparelho_com_onze_digitos_no_uuid_nao_e_cpf(banco_serving):
    linha = ALERTA | {"alerta_id": str(uuid.uuid4()), "entidade_tipo": "dispositivo",
                      "entidade_id": "eaca0543-9f2a-4aa6-902c-736255608753"}
    with psycopg.connect(banco_serving) as conn:
        _inserir(conn, "alerta", linha)
        conn.rollback()
