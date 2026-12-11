"""Religamento e queda de conexão no ao vivo (FR-026, FR-028).

Dois bancos idênticos (o segundo criado como cópia do primeiro, logo depois do histórico): um roda
o ao vivo direto e o outro com interrupção ou queda. O plano de cada dia depende só do estado no
início do dia, então os dois terminam com o mesmo conteúdo, sem perda nem duplicidade.
"""

from __future__ import annotations

import io
import json

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict

from db.tests.fixtures import apagar_banco, dsn_papel, trocar_banco
from simulator.tests.conftest import carregar_reduzida, novo_banco_migrado
from simulator.tests.test_ao_vivo import SEGUNDOS, rodar_ao_vivo

DIAS = 2


class Interrompido(Exception):
    pass


@pytest.fixture
def par_de_bancos(postgres_servidor):
    """(admin A, simulador A, admin B, simulador B) com o mesmo histórico reduzido."""
    admin_a, simulador_a = novo_banco_migrado(postgres_servidor)
    carregar_reduzida(simulador_a, saida=io.StringIO())
    nome_a = conninfo_to_dict(admin_a)["dbname"]
    nome_b = f"{nome_a}_copia"
    with psycopg.connect(postgres_servidor, autocommit=True) as conn:
        conn.execute(
            sql.SQL("CREATE DATABASE {} TEMPLATE {}").format(
                sql.Identifier(nome_b), sql.Identifier(nome_a)
            )
        )
    admin_b = trocar_banco(postgres_servidor, nome_b)
    yield admin_a, simulador_a, admin_b, dsn_papel(admin_b, "simulador")
    apagar_banco(postgres_servidor, nome_a)
    apagar_banco(postgres_servidor, nome_b)


def resumo(dsn: str) -> dict:
    """Conteúdo do ao vivo sem chaves geradas por sequência (podem ter lacunas)."""
    with psycopg.connect(dsn) as conn:
        def um(consulta):
            return conn.execute(consulta).fetchall()

        return {
            "calendario": um("SELECT data_referencia FROM core.calendario_operacional "
                             "ORDER BY 1"),
            "clientes": um("SELECT cpf FROM core.cliente ORDER BY 1"),
            "propostas": um(
                "SELECT c.cpf, p.criado_em, p.status, p.valor_solicitado, p.dispositivo_id "
                "FROM core.proposta AS p JOIN core.cliente AS c USING (cliente_id) "
                "ORDER BY 1, 2, 5"
            ),
            "contratos": um("SELECT count(*), sum(saldo_devedor) FROM core.contrato"),
            "parcelas": um("SELECT status, count(*), sum(valor_pago) FROM core.parcela "
                           "GROUP BY 1 ORDER BY 1"),
            "pagamentos": um("SELECT count(*), count(DISTINCT idempotency_key), "
                             "count(DISTINCT parcela_id), sum(valor) FROM core.pagamento"),
        }


def _sem_duplicidade(dsn: str) -> None:
    with psycopg.connect(dsn) as conn:
        total, chaves, parcelas = conn.execute(
            "SELECT count(*), count(DISTINCT idempotency_key), count(DISTINCT parcela_id) "
            "FROM core.pagamento"
        ).fetchone()
    assert total == chaves == parcelas


def test_religamento_no_meio_do_dia_continua_da_proxima_operacao(par_de_bancos):
    admin_a, simulador_a, admin_b, simulador_b = par_de_bancos
    rodar_ao_vivo(simulador_a, DIAS * SEGUNDOS)

    def interromper(dia, indice):
        if indice == 3:
            raise Interrompido

    with pytest.raises(Interrompido):
        rodar_ao_vivo(simulador_b, DIAS * SEGUNDOS, ao_aplicar_operacao=interromper)
    with psycopg.connect(admin_b) as conn:
        assert conn.execute(
            "SELECT operacoes_aplicadas FROM simulador.progresso"
        ).fetchall() == [(4,)]

    resultado, eventos = rodar_ao_vivo(simulador_b, DIAS * SEGUNDOS)
    retomado = [e for e in eventos if e["evento"] == "dia_retomado"]
    assert retomado and retomado[0]["operacao"] == 4
    assert len(resultado["dias_fechados"]) == DIAS
    assert resumo(admin_b) == resumo(admin_a)
    _sem_duplicidade(admin_b)


def test_queda_de_conexao_no_ao_vivo_sem_perda_nem_duplicidade(par_de_bancos):
    admin_a, simulador_a, admin_b, simulador_b = par_de_bancos
    rodar_ao_vivo(simulador_a, DIAS * SEGUNDOS)

    quedas = {"n": 0}

    def derrubar(dia, indice):
        if indice in (2, 5) and quedas["n"] < 2:
            quedas["n"] += 1
            with psycopg.connect(admin_b, autocommit=True) as conn:
                conn.execute(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE usename = 'simulador' AND datname = current_database()"
                )

    _, eventos = rodar_ao_vivo(simulador_b, DIAS * SEGUNDOS, ao_aplicar_operacao=derrubar)
    perdidas = [e for e in eventos if e["evento"] == "conexao_perdida"]
    assert len(perdidas) >= 2
    assert all("data_referencia" in e and "operacao" in e for e in perdidas)
    assert resumo(admin_b) == resumo(admin_a)
    _sem_duplicidade(admin_b)
    assert json.dumps(eventos, default=str).count("conexao_retomada") >= 2
