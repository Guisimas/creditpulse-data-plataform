"""Retomada, recusa e limpeza da carga histórica (US3 cenário 6; FR-026, FR-027)."""

from __future__ import annotations

import io
import json

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict

from simulator import __main__ as cli
from simulator.historico import CargaRecusada
from simulator.tests.conftest import carregar_reduzida, fotografia, toml_reduzido


class Interrompida(Exception):
    pass


def _parar_depois_de(dias: int):
    contador = {"n": 0}

    def ao_fechar_dia(_dia):
        contador["n"] += 1
        if contador["n"] == dias:
            raise Interrompida

    return ao_fechar_dia


def test_carga_interrompida_e_retomada_fica_igual(carga_reduzida, banco_limpo):
    admin, simulador = banco_limpo
    with pytest.raises(Interrompida):
        carregar_reduzida(simulador, saida=io.StringIO(), ao_fechar_dia=_parar_depois_de(40))
    with psycopg.connect(admin) as conn:
        assert conn.execute("SELECT count(*) FROM core.calendario_operacional").fetchone()[0] == 40

    log = io.StringIO()
    carregar_reduzida(simulador, saida=log)
    eventos = [json.loads(linha) for linha in log.getvalue().splitlines()]
    inicio = next(e for e in eventos if e["evento"] == "carga_iniciada")
    assert inicio["retomando_de"] == "2025-02-10"
    assert fotografia(admin) == fotografia(carga_reduzida)


def test_queda_de_conexao_durante_a_carga_e_retomada(carga_reduzida, banco_limpo):
    admin, simulador = banco_limpo
    derrubadas = {"n": 0}

    def derrubar(dia):
        if dia.day == 15 and derrubadas["n"] < 3:  # uma queda por mês, nos 3 primeiros
            derrubadas["n"] += 1
            with psycopg.connect(admin, autocommit=True) as conn:
                conn.execute(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE usename = 'simulador' AND datname = current_database()"
                )

    log = io.StringIO()
    carregar_reduzida(simulador, saida=log, ao_fechar_dia=derrubar)
    eventos = [json.loads(linha)["evento"] for linha in log.getvalue().splitlines()]
    assert eventos.count("conexao_perdida") >= 3
    assert eventos.count("conexao_retomada") == 3
    assert fotografia(admin) == fotografia(carga_reduzida)


def _ambiente(monkeypatch, tmp_path, admin):
    partes = conninfo_to_dict(admin)
    monkeypatch.setattr("db.conexao.RAIZ", tmp_path)
    monkeypatch.setenv("PG_HOST", partes["host"])
    monkeypatch.setenv("PG_PORTA", str(partes["port"]))
    monkeypatch.setenv("PG_BANCO_OLTP", partes["dbname"])
    monkeypatch.setenv("PG_ADMIN_USUARIO", partes["user"])
    monkeypatch.setenv("PG_ADMIN_SENHA", partes["password"])
    monkeypatch.setenv("PG_SIMULADOR_SENHA", "simulador-teste")
    for chave in ("SIM_SEMENTE", "SIM_RITMO", "SIM_MAX_MINUTOS"):
        monkeypatch.delenv(chave, raising=False)


def test_outra_semente_e_recusada_e_limpar_recarrega(
    carga_reduzida, banco_limpo, tmp_path, monkeypatch, capsys
):
    admin, simulador = banco_limpo
    _ambiente(monkeypatch, tmp_path, admin)
    original = tmp_path / "reduzida.toml"
    original.write_text(toml_reduzido(), encoding="utf-8")
    outra = tmp_path / "outra.toml"
    outra.write_text(toml_reduzido(semente=999), encoding="utf-8")

    # Uma carga parcial com a semente do teste ...
    with pytest.raises(Interrompida):
        carregar_reduzida(simulador, saida=io.StringIO(), ao_fechar_dia=_parar_depois_de(5))
    # ... recusa outra semente, com a instrução de limpeza, sem tocar nos dados.
    assert cli.main(["seed", "--config", str(outra)]) == 2
    assert "make seed LIMPAR=1" in capsys.readouterr().err
    with psycopg.connect(admin) as conn:
        assert conn.execute("SELECT count(*) FROM core.calendario_operacional").fetchone()[0] == 5

    # --limpar apaga o core (exceto produto) e carrega do zero.
    assert cli.main(["seed", "--config", str(original), "--limpar"]) == 0
    assert fotografia(admin) == fotografia(carga_reduzida)


def test_banco_com_dados_sem_registro_e_recusado(banco_limpo):
    admin, simulador = banco_limpo
    with psycopg.connect(admin) as conn:
        conn.execute("INSERT INTO core.calendario_operacional VALUES ('2024-12-31')")
    with pytest.raises(CargaRecusada, match="LIMPAR=1"):
        carregar_reduzida(simulador, saida=io.StringIO())
