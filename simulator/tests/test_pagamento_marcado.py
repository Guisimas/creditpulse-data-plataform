"""Pagamento marcado sobre um histórico reduzido."""

from __future__ import annotations

import io
from collections.abc import Iterator
from datetime import datetime
from decimal import Decimal

import psycopg
import pytest

from db.tests.fixtures import apagar_banco
from simulator import pagamento_marcado
from simulator.tests.conftest import carregar_reduzida, novo_banco_migrado


@pytest.fixture(scope="module")
def carteira(postgres_servidor: str) -> Iterator[tuple[str, str]]:
    """Histórico reduzido só deste módulo (os testes gravam pagamentos)."""
    admin, simulador = novo_banco_migrado(postgres_servidor)
    carregar_reduzida(simulador, saida=io.StringIO())
    yield admin, simulador
    apagar_banco(postgres_servidor, psycopg.conninfo.conninfo_to_dict(admin)["dbname"])


def _contrato(admin: str, status: str = "ativo") -> int:
    with psycopg.connect(admin) as conn:
        dia = pagamento_marcado.dia_corrente(conn)
        linha = conn.execute(
            "SELECT co.contrato_id FROM core.contrato co WHERE co.status = %s AND EXISTS ("
            "SELECT 1 FROM core.parcela p WHERE p.contrato_id = co.contrato_id "
            "AND p.status = 'aberta' AND p.data_vencimento > %s) ORDER BY co.contrato_id LIMIT 1",
            [status, dia],
        ).fetchone()
    assert linha, f"sem contrato {status} para o teste"
    return linha[0]


def test_paga_a_proxima_parcela_e_devolve_commit_e_saldo(carteira):
    admin, simulador = carteira
    contrato = _contrato(admin)
    with psycopg.connect(admin) as conn:
        (saldo_antes,) = conn.execute("SELECT saldo_devedor FROM core.contrato "
                                      "WHERE contrato_id = %s", [contrato]).fetchone()
        (numero,) = conn.execute("SELECT min(numero) FROM core.parcela WHERE contrato_id = %s "
                                 "AND status = 'aberta' AND data_vencimento > %s",
                                 [contrato, pagamento_marcado.dia_corrente(conn)]).fetchone()
    antes = datetime.now().astimezone()
    resultado = pagamento_marcado.executar(simulador, contrato)
    assert datetime.fromisoformat(resultado["commit_em"]) >= antes
    assert resultado["parcela"] == numero
    assert Decimal(resultado["saldo_contrato_antes"]) == saldo_antes
    assert Decimal(resultado["saldo_contrato_depois"]) \
        == saldo_antes - Decimal(resultado["amortizacao"])
    assert Decimal(resultado["amortizacao"]) > 0
    assert resultado["saldo_segmento_esperado"] is None  # sem o serving neste teste
    with psycopg.connect(admin) as conn:
        parcela = conn.execute("SELECT status, data_pagamento FROM core.parcela "
                               "WHERE contrato_id = %s AND numero = %s",
                               [contrato, numero]).fetchone()
        pagamentos = conn.execute(
            "SELECT count(*) FROM core.pagamento WHERE idempotency_key = %s",
            [pagamento_marcado.chave_marcada(contrato, numero)]).fetchone()[0]
    assert parcela[0] == "paga"
    assert pagamentos == 1


def test_paga_a_parcela_vencida_mais_antiga(carteira):
    admin, simulador = carteira
    with psycopg.connect(admin) as conn:
        contrato, numero, qtd = conn.execute(
            "SELECT p.contrato_id, min(p.numero), count(*) FROM core.parcela p "
            "JOIN core.contrato c ON c.contrato_id = p.contrato_id "
            "WHERE p.status = 'vencida' AND c.status = 'ativo' "
            "GROUP BY p.contrato_id HAVING count(*) > 1 ORDER BY 1 LIMIT 1").fetchone()
    resultado = pagamento_marcado.executar(simulador, contrato, vencida=True)
    assert resultado["parcela"] == numero
    with psycopg.connect(admin) as conn:
        status = dict(conn.execute("SELECT status, count(*) FROM core.parcela "
                                   "WHERE contrato_id = %s GROUP BY status",
                                   [contrato]).fetchall())
        (paga,) = conn.execute("SELECT status FROM core.parcela WHERE contrato_id = %s "
                               "AND numero = %s", [contrato, numero]).fetchone()
    assert paga == "paga_atraso" and status["vencida"] == qtd - 1


def test_saldo_esperado_do_segmento(carteira, monkeypatch):
    _, simulador = carteira
    contrato = _contrato(carteira[0])
    monkeypatch.setattr(pagamento_marcado, "saldo_segmento",
                        lambda dsn, modalidade, uf: Decimal("1000.00"))
    resultado = pagamento_marcado.executar(simulador, contrato, "dsn-falso")
    assert Decimal(resultado["saldo_segmento_esperado"]) \
        == Decimal("1000.00") - Decimal(resultado["amortizacao"])


def test_chave_diferente_da_do_simulador():
    from simulator.aleatorio import chave_idempotencia

    assert pagamento_marcado.chave_marcada(1, 2) != chave_idempotencia(1, 2)


def test_recusa_contrato_inativo_ou_inexistente(carteira):
    admin, simulador = carteira
    with psycopg.connect(admin) as conn:
        linha = conn.execute("SELECT contrato_id FROM core.contrato WHERE status <> 'ativo' "
                             "LIMIT 1").fetchone()
    assert linha, "o histórico reduzido não tem contrato inativo"
    with pytest.raises(pagamento_marcado.PreCondicao, match="não está ativo"):
        pagamento_marcado.executar(simulador, linha[0])
    with pytest.raises(pagamento_marcado.PreCondicao, match="não existe"):
        pagamento_marcado.executar(simulador, 999_999_999)


def test_main_sem_env_e_pre_condicao(monkeypatch, tmp_path):
    monkeypatch.setattr("db.conexao.RAIZ", tmp_path)
    for nome in ("PG_HOST", "PG_SIMULADOR_SENHA"):
        monkeypatch.delenv(nome, raising=False)
    assert pagamento_marcado.main(["--contrato", "1"]) == 2
