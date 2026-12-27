"""Banco `serving` na fase 4: colunas de envio, resumos, PD, visão de leitura e papéis novos."""

from __future__ import annotations

import uuid

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict

from db.tests.fixtures import SENHA_TESTE, dsn_papel, trocar_banco
from db.tests.test_serving import ALERTA, POSICAO

DISPOSITIVO = "9fad20ad-1c5e-4a3b-9d11-7e0f3c2b8a61"
RESUMO = {
    "data_referencia": "2026-03-01", "complemento": 0, "qtd_contratos": 2,
    "saldo_total": "1500.00",
}


def _alerta(conn: psycopg.Connection, **campos) -> str:
    alerta_id = str(uuid.uuid4())
    linha = dict(ALERTA) | {"alerta_id": alerta_id} | campos
    colunas = ", ".join(linha)
    conn.execute(
        f"INSERT INTO serving.alerta ({colunas}) VALUES ({', '.join(['%s'] * len(linha))})",
        list(linha.values()),
    )
    return alerta_id


def _resumo(conn: psycopg.Connection, **campos) -> str:
    resumo_id = str(uuid.uuid4())
    linha = dict(RESUMO) | {"resumo_id": resumo_id} | campos
    colunas = ", ".join(linha)
    conn.execute(
        f"INSERT INTO serving.resumo_envio ({colunas}) "
        f"VALUES ({', '.join(['%s'] * len(linha))})",
        list(linha.values()),
    )
    return resumo_id


RECUSAS = (psycopg.errors.CheckViolation, psycopg.errors.NotNullViolation,
           psycopg.errors.UniqueViolation, psycopg.errors.ForeignKeyViolation)


@pytest.mark.parametrize(
    "campos",
    [
        {"status_envio": "perdido"},
        {"status_envio": "enviado", "enviado_em": "2026-03-01T10:10:05Z"},  # sem mensagem_id
        {"status_envio": "enviado", "mensagem_id": "123"},  # sem enviado_em
        {"tentativas": -1},
        {"motivo": "falhou em https://discord.com/api/webhooks/1/abc"},
        {"motivo": "falhou em https://DISCORDAPP.com/api/webhooks/1/abc"},
        {"mensagem_id": "1" * 26},
    ],
)
def test_colunas_de_envio_do_alerta_recusam_valor_invalido(banco_serving, campos):
    with psycopg.connect(banco_serving) as conn, pytest.raises(
        RECUSAS + (psycopg.errors.StringDataRightTruncation,)
    ):
        _alerta(conn, **campos)


def test_resumo_so_em_alerta_de_faixa(banco_serving):
    with psycopg.connect(banco_serving) as conn:
        resumo_id = _resumo(conn, data_referencia="2026-03-02")
        _alerta(conn, tipo="FAIXA_ATRASO", resumo_id=resumo_id)
        with pytest.raises(psycopg.errors.CheckViolation):
            _alerta(conn, tipo="VELOCITY_CHECK", resumo_id=resumo_id)


def test_resumo_inexistente_e_recusado(banco_serving):
    with psycopg.connect(banco_serving) as conn, pytest.raises(
        psycopg.errors.ForeignKeyViolation
    ):
        _alerta(conn, tipo="FAIXA_ATRASO", resumo_id=str(uuid.uuid4()))


def test_alerta_enviado_completo_e_aceito(banco_serving):
    with psycopg.connect(banco_serving) as conn:
        _alerta(conn, status_envio="enviado", enviado_em="2026-03-01T10:10:05Z",
                mensagem_id="1234567890123456789", tentativas=1)
        _alerta(conn, status_envio="enviando", reservado_em="2026-03-01T10:10:01Z")
        _alerta(conn, status_envio="falhou", motivo="envio_incerto")


@pytest.mark.parametrize(
    "campos",
    [
        {"complemento": -1},
        {"qtd_contratos": 0},
        {"saldo_total": "-0.01"},
        {"status_envio": "perdido"},
        {"status_envio": "enviado", "enviado_em": "2026-03-01T10:10:05Z"},
        {"tentativas": -1},
        {"motivo": "https://discord.com/api/webhooks/9/xyz"},
    ],
)
def test_resumo_recusa_valor_invalido(banco_serving, campos):
    with psycopg.connect(banco_serving) as conn, pytest.raises(RECUSAS):
        _resumo(conn, data_referencia="2026-04-01", **campos)


def test_resumo_unico_por_dia_e_complemento(banco_serving):
    with psycopg.connect(banco_serving, autocommit=True) as conn:
        _resumo(conn, data_referencia="2026-04-02", complemento=0)
        _resumo(conn, data_referencia="2026-04-02", complemento=1)
        with pytest.raises(psycopg.errors.UniqueViolation):
            _resumo(conn, data_referencia="2026-04-02", complemento=1)


PD = {
    "contrato_id": 1, "data_referencia": "2026-03-01", "pd": "0.123456", "faixa_risco": "medio",
    "versao_modelo": "pd-v1", "escorado_em": "2026-03-02T03:00:00Z",
}


def test_pd_contrato_nasce_vazia(banco_serving):
    with psycopg.connect(banco_serving) as conn:
        assert conn.execute("SELECT count(*) FROM serving.pd_contrato").fetchone()[0] == 0


@pytest.mark.parametrize(
    ("campo", "valor"),
    [
        ("pd", "1.000001"),
        ("pd", "-0.1"),
        ("faixa_risco", "nulo"),
        ("versao_modelo", None),
        ("versao_modelo", "  "),
        ("escorado_em", None),
    ],
)
def test_pd_contrato_recusa_valor_invalido(banco_serving, campo, valor):
    linha = dict(PD) | {campo: valor}
    with psycopg.connect(banco_serving) as conn, pytest.raises(RECUSAS):
        conn.execute(
            f"INSERT INTO serving.pd_contrato ({', '.join(linha)}) "
            f"VALUES ({', '.join(['%s'] * len(linha))})",
            list(linha.values()),
        )


def test_pd_contrato_chave_por_contrato_e_dia(banco_serving):
    with psycopg.connect(banco_serving) as conn:
        for linha in (PD | {"contrato_id": 900}, PD | {"contrato_id": 900, "data_referencia":
                                                        "2026-03-02"}):
            conn.execute(
                f"INSERT INTO serving.pd_contrato ({', '.join(linha)}) "
                f"VALUES ({', '.join(['%s'] * len(linha))})",
                list(linha.values()),
            )
        with pytest.raises(psycopg.errors.UniqueViolation):
            conn.execute(
                f"INSERT INTO serving.pd_contrato ({', '.join(PD)}) "
                f"VALUES ({', '.join(['%s'] * len(PD))})",
                list((PD | {"contrato_id": 900}).values()),
            )
        conn.rollback()


def test_visao_de_consumo_abrevia_dispositivo_e_mantem_cpf_mascarado(banco_serving):
    with psycopg.connect(banco_serving, autocommit=True) as conn:
        disp = _alerta(conn, entidade_tipo="dispositivo", entidade_id=DISPOSITIVO)
        cpf = _alerta(conn)
    with psycopg.connect(dsn_papel(banco_serving, "api_reader")) as conn:
        linhas = dict(conn.execute(
            "SELECT alerta_id::TEXT, entidade_exibida FROM serving.alerta_consumo "
            "WHERE alerta_id IN (%s, %s)", (disp, cpf)).fetchall())
        colunas = [c.name for c in conn.execute(
            "SELECT * FROM serving.alerta_consumo LIMIT 0").description]
    assert linhas == {disp: "9fad20ad…", cpf: "***.456.789-**"}
    for interna in ("entidade_id", "mensagem_id", "motivo", "reservado_em", "tentativas"):
        assert interna not in colunas


@pytest.mark.parametrize("papel", ["api_reader", "powerbi_reader"])
def test_leitores_veem_a_visao_e_nao_a_tabela_de_alertas(banco_serving, papel):
    with psycopg.connect(dsn_papel(banco_serving, papel)) as conn:
        conn.execute("SELECT count(*) FROM serving.alerta_consumo")
        conn.execute("SELECT count(*) FROM serving.pd_contrato")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("SELECT entidade_id FROM serving.alerta")


@pytest.mark.parametrize(
    ("papel", "comando"),
    [
        ("api_reader", "INSERT INTO serving.pd_contrato (contrato_id) VALUES (1)"),
        ("api_reader", "UPDATE serving.posicao_contrato SET dias_atraso = 0"),
        ("api_reader", "DELETE FROM serving.cliente_features"),
        ("api_reader", "SELECT * FROM serving.parametro_provisao"),
        ("api_reader", "SELECT * FROM serving.resumo_envio"),
        ("powerbi_reader", "INSERT INTO serving.pd_contrato (contrato_id) VALUES (1)"),
        ("powerbi_reader", "UPDATE serving.posicao_carteira SET qtd_contratos = 0"),
        ("powerbi_reader", "SELECT * FROM serving.cliente_features"),
        ("powerbi_reader", "SELECT * FROM serving.resumo_envio"),
        ("alerta_envio", "UPDATE serving.alerta SET descricao = 'x'"),
        ("alerta_envio", "UPDATE serving.alerta SET entidade_id = 'x'"),
        ("alerta_envio", "INSERT INTO serving.alerta (alerta_id) VALUES (gen_random_uuid())"),
        ("alerta_envio", "DELETE FROM serving.alerta"),
        ("alerta_envio", "DELETE FROM serving.resumo_envio"),
        ("alerta_envio", "UPDATE serving.posicao_contrato SET dias_atraso = 0"),
        ("alerta_envio", "SELECT * FROM serving.pd_contrato"),
        ("flink_writer", "INSERT INTO serving.pd_contrato (contrato_id) VALUES (1)"),
        ("flink_writer", "SELECT * FROM serving.resumo_envio"),
    ],
)
def test_papeis_novos_nao_tem_acesso_fora_do_contrato(banco_serving, papel, comando):
    with psycopg.connect(dsn_papel(banco_serving, papel)) as conn, pytest.raises(
        psycopg.errors.InsufficientPrivilege
    ):
        conn.execute(comando)


def test_alerta_envio_atualiza_so_as_colunas_de_envio(banco_serving):
    with psycopg.connect(banco_serving, autocommit=True) as conn:
        alerta_id = _alerta(conn, tipo="FAIXA_ATRASO")
        conn.execute("INSERT INTO serving.posicao_contrato ({}) VALUES ({})".format(
            ", ".join(POSICAO), ", ".join(["%s"] * len(POSICAO))),
            list((POSICAO | {"contrato_id": 4242}).values()))
    with psycopg.connect(dsn_papel(banco_serving, "alerta_envio"), autocommit=True) as conn:
        resumo_id = _resumo(conn, data_referencia="2026-05-01")
        conn.execute(
            "UPDATE serving.alerta SET status_envio = 'enviando', reservado_em = now(), "
            "tentativas = tentativas + 1, resumo_id = %s WHERE alerta_id = %s",
            (resumo_id, alerta_id))
        conn.execute(
            "UPDATE serving.alerta SET status_envio = 'enviado', enviado_em = now(), "
            "mensagem_id = '42', motivo = NULL WHERE alerta_id = %s", (alerta_id,))
        conn.execute("UPDATE serving.resumo_envio SET status_envio = 'enviado', "
                     "enviado_em = now(), mensagem_id = '43' WHERE resumo_id = %s", (resumo_id,))
        (saldo,) = conn.execute("SELECT saldo_devedor FROM serving.posicao_contrato "
                                "WHERE contrato_id = 4242").fetchone()
    assert str(saldo) == "1000.00"
    with psycopg.connect(banco_serving) as conn:
        assert conn.execute("SELECT status_envio, mensagem_id FROM serving.alerta "
                            "WHERE alerta_id = %s", (alerta_id,)).fetchone() == ("enviado", "42")


def test_databricks_writer_sem_login(banco_serving):
    with psycopg.connect(banco_serving) as conn:
        (pode_logar,) = conn.execute(
            "SELECT rolcanlogin FROM pg_roles WHERE rolname = 'databricks_writer'").fetchone()
    assert pode_logar is False


@pytest.mark.parametrize("papel", ["api_reader", "powerbi_reader", "alerta_envio"])
def test_papeis_novos_nao_acessam_o_oltp(banco_migrado, banco_serving, papel):
    dsn = trocar_banco(banco_migrado, conninfo_to_dict(banco_migrado)["dbname"],
                       user=papel, password=SENHA_TESTE[papel])
    with psycopg.connect(dsn) as conn, pytest.raises(psycopg.errors.InsufficientPrivilege):
        conn.execute("SELECT count(*) FROM core.contrato")


def test_visao_de_entrada_do_espelho_nao_toca_nas_colunas_de_envio(banco_serving):
    alerta_id = str(uuid.uuid4())
    linha = dict(ALERTA) | {"alerta_id": alerta_id}
    dsn = dsn_papel(banco_serving, "flink_writer")
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("INSERT INTO serving.alerta_entrada ({}) VALUES ({})".format(
            ", ".join(linha), ", ".join(["%s"] * len(linha))), list(linha.values()))
    with psycopg.connect(banco_serving, autocommit=True) as conn:
        conn.execute("UPDATE serving.alerta SET status_envio = 'enviado', enviado_em = now(), "
                     "mensagem_id = '7', tentativas = 1 WHERE alerta_id = %s", (alerta_id,))
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("INSERT INTO serving.alerta_entrada ({}) VALUES ({})".format(
            ", ".join(linha), ", ".join(["%s"] * len(linha))), list(linha.values()))
    with psycopg.connect(banco_serving) as conn:
        assert conn.execute(
            "SELECT status_envio, mensagem_id, tentativas FROM serving.alerta "
            "WHERE alerta_id = %s", (alerta_id,)).fetchone() == ("enviado", "7", 1)
        colunas = [c.name for c in conn.execute(
            "SELECT * FROM serving.alerta_entrada LIMIT 0").description]
    for envio in ("status_envio", "mensagem_id", "resumo_id", "reservado_em", "tentativas",
                  "motivo"):
        assert envio not in colunas
