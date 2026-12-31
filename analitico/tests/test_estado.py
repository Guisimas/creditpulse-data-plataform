"""Estado atual de cada tabela: a versão mais nova por chave, apagadas fora, sem dado pessoal."""

from __future__ import annotations

from datetime import date, datetime

import pytest

from analitico import estado
from analitico.tabelas import TABELAS
from analitico.tests.conftest import criar_df


def _cal(dia: int, commit_s: int, lsn: int, op: str = "c", fechado_h: int = 0) -> dict:
    return {"data_referencia": date(2026, 1, dia), "fechado_em": datetime(2026, 1, dia, fechado_h),
            "op": op, "lsn": lsn, "commit_em": datetime(2026, 12, 29, 10, 0, commit_s),
            "dia_simulado": date(2026, 1, dia)}


def _novas(spark, linhas):
    return criar_df(spark, linhas, TABELAS["calendario_operacional"].ddl(com_op=True))


@pytest.fixture
def memoria(spark):
    return estado.EstadoMemoria(spark)


def _horas(memoria) -> dict:
    # A hora pelo Spark, no fuso da sessão (o `collect` converteria para o fuso da máquina).
    from pyspark.sql import functions as F

    linhas = memoria.ler("calendario_operacional").select(
        "data_referencia", F.hour("fechado_em").alias("hora")).collect()
    return {r.data_referencia.day: r.hora for r in linhas}


def test_fica_a_versao_de_maior_commit_e_lsn(spark, memoria):
    contagem = memoria.aplicar("calendario_operacional", _novas(spark, [
        _cal(1, 10, 5, fechado_h=1), _cal(1, 10, 7, fechado_h=2),  # mesmo commit: vence o lsn
        _cal(2, 12, 1, fechado_h=3), _cal(2, 11, 9, fechado_h=4),  # vence o commit
    ]))
    assert contagem == {"inseridas": 2, "atualizadas": 0, "apagadas": 0}
    assert _horas(memoria) == {1: 2, 2: 3}

    # Uma versão mais antiga que chega depois não substitui a atual.
    contagem = memoria.aplicar("calendario_operacional", _novas(spark, [
        _cal(1, 9, 99, fechado_h=5), _cal(2, 13, 1, fechado_h=6)]))
    assert contagem == {"inseridas": 0, "atualizadas": 1, "apagadas": 0}
    assert _horas(memoria) == {1: 2, 2: 6}


def test_op_d_apaga(spark, memoria):
    memoria.aplicar("calendario_operacional", _novas(spark, [_cal(1, 10, 1), _cal(2, 10, 2)]))
    contagem = memoria.aplicar("calendario_operacional", _novas(spark, [_cal(1, 20, 1, op="d")]))
    assert contagem == {"inseridas": 0, "atualizadas": 0, "apagadas": 1}
    assert set(_horas(memoria)) == {2}
    # Apagar o que não existe não muda nada.
    contagem = memoria.aplicar("calendario_operacional", _novas(spark, [_cal(5, 20, 1, op="d")]))
    assert contagem == {"inseridas": 0, "atualizadas": 0, "apagadas": 0}


def test_retrato_repetido_conta_uma_vez(spark, memoria):
    memoria.aplicar("calendario_operacional", _novas(spark, [_cal(1, 10, 1), _cal(2, 10, 2)]))
    # A sessão seguinte relê o banco: as mesmas chaves, com `op = r` e `commit_em` maior.
    contagem = memoria.aplicar("calendario_operacional", _novas(spark, [
        _cal(1, 50, 1, op="r"), _cal(2, 50, 2, op="r")]))
    assert contagem == {"inseridas": 0, "atualizadas": 2, "apagadas": 0}
    assert memoria.ler("calendario_operacional").count() == 2


def test_sessao_nova_recria_o_estado(spark, memoria):
    memoria.aplicar("calendario_operacional", _novas(spark, [_cal(1, 10, 1)]))
    memoria.recriar()
    for tabela in TABELAS:
        assert memoria.ler(tabela).count() == 0
        assert memoria.ler(tabela).columns == [*TABELAS[tabela].nomes, "commit_em", "lsn",
                                               "dia_simulado"]


def test_estado_do_cliente_sem_cpf_nem_nome(spark, memoria):
    linha = {"cliente_id": 1, "data_nascimento": date(1980, 1, 1), "uf": "SP", "municipio": "X",
             "renda_mensal": None, "score_bureau": 500, "criado_em": None, "atualizado_em": None,
             "op": "c", "lsn": 1, "commit_em": datetime(2026, 12, 29), "dia_simulado": None,
             "cpf": "00000000000", "nome": "Fulano"}
    ddl = TABELAS["cliente"].ddl(com_op=True) + ", cpf STRING, nome STRING"
    memoria.aplicar("cliente", criar_df(spark, [linha], ddl))
    colunas = memoria.ler("cliente").columns
    assert "cpf" not in colunas and "nome" not in colunas
    assert not estado.PROIBIDAS & set(colunas)


def test_merge_do_delta_escolhe_a_versao_pela_mesma_regra():
    sql = estado.sql_merge("workspace.creditpulse.estado_parcela", "_novas", TABELAS["parcela"])
    assert "ON t.parcela_id = s.parcela_id" in sql
    assert ("s.commit_em > t.commit_em OR (s.commit_em = t.commit_em AND s.lsn > t.lsn)"
            in sql)
    assert "s.op = 'd' THEN DELETE" in sql
    assert "WHEN NOT MATCHED AND s.op <> 'd' THEN INSERT" in sql
    assert "cpf" not in sql and " op," not in sql.split("INSERT", 1)[1]
