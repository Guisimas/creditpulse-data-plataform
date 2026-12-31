"""Senhas e LOGIN dos papéis a partir do .env, sem segredo em log."""

from __future__ import annotations

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict

from db import papeis
from db.migrar import PASTA_SERVING, migrar
from db.tests.fixtures import apagar_banco, criar_banco, trocar_banco


@pytest.fixture
def migrado(banco_vazio):
    migrar(banco_vazio)
    return banco_vazio


def test_define_senhas_ativa_login_e_e_idempotente(migrado):
    senhas = {"simulador": "senha-um-teste", "debezium": "senha-dois-teste"}
    assert papeis.definir_senhas(migrado, senhas) == ["simulador", "debezium"]
    assert papeis.definir_senhas(migrado, senhas) == ["simulador", "debezium"]
    banco = conninfo_to_dict(migrado)["dbname"]
    for papel, senha in senhas.items():
        dsn = trocar_banco(migrado, banco, user=papel, password=senha)
        with psycopg.connect(dsn) as conn:
            assert conn.execute("SELECT current_user").fetchone()[0] == papel


@pytest.fixture
def serving_migrado(postgres_servidor):
    nome = criar_banco(postgres_servidor)
    dsn = trocar_banco(postgres_servidor, nome)
    migrar(dsn, PASTA_SERVING)
    yield nome
    apagar_banco(postgres_servidor, nome)


def test_main_le_o_env_e_nao_loga_senha(migrado, serving_migrado, monkeypatch, capsys):
    partes = conninfo_to_dict(migrado)
    monkeypatch.setattr("db.conexao.RAIZ", __import__("pathlib").Path("/nao-existe"))
    monkeypatch.setenv("PG_HOST", partes["host"])
    monkeypatch.setenv("PG_PORTA", str(partes["port"]))
    monkeypatch.setenv("PG_BANCO_OLTP", partes["dbname"])
    monkeypatch.setenv("PG_ADMIN_USUARIO", partes["user"])
    monkeypatch.setenv("PG_ADMIN_SENHA", partes["password"])
    monkeypatch.setenv("PG_SIMULADOR_SENHA", "senha-secreta-simulador")
    monkeypatch.setenv("PG_DEBEZIUM_SENHA", "senha-secreta-debezium")
    monkeypatch.setenv("PG_BANCO_SERVING", serving_migrado)
    monkeypatch.setenv("PG_FLINK_SENHA", "senha-secreta-flink")
    monkeypatch.setenv("PG_API_SENHA", "senha-secreta-api")
    monkeypatch.setenv("PG_POWERBI_SENHA", "senha-secreta-powerbi")
    monkeypatch.setenv("PG_ALERTA_ENVIO_SENHA", "senha-secreta-alerta")
    monkeypatch.setenv("PG_DATABRICKS_SENHA", "senha-secreta-databricks")

    assert papeis.main([]) == 0

    saida = capsys.readouterr()
    senhas = ("senha-secreta-simulador", "senha-secreta-debezium", "senha-secreta-flink",
              "senha-secreta-api", "senha-secreta-powerbi", "senha-secreta-alerta",
              "senha-secreta-databricks", partes["password"])
    for senha in senhas:
        assert senha not in saida.out + saida.err
    for papel, senha in (("flink_writer", "senha-secreta-flink"),
                         ("api_reader", "senha-secreta-api"),
                         ("powerbi_reader", "senha-secreta-powerbi"),
                         ("alerta_envio", "senha-secreta-alerta"),
                         ("databricks_writer", "senha-secreta-databricks")):
        dsn = trocar_banco(migrado, serving_migrado, user=papel, password=senha)
        with psycopg.connect(dsn) as conn:
            assert conn.execute("SELECT current_user").fetchone()[0] == papel


def test_main_sem_senhas_sai_com_2(monkeypatch):
    monkeypatch.setattr("db.conexao.RAIZ", __import__("pathlib").Path("/nao-existe"))
    monkeypatch.delenv("PG_SIMULADOR_SENHA", raising=False)
    monkeypatch.delenv("PG_DEBEZIUM_SENHA", raising=False)
    assert papeis.main([]) == 2
