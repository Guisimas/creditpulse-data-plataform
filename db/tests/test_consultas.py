"""Consulta de referência do over90 (mesma definição da medida do painel)."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

import psycopg
import pytest

from db import consultas
from db.tests.fixtures import dsn_papel
from db.tests.test_serving import CARTEIRA, POSICAO


def _carteira(conn, modalidade, uf, total, mais_90):
    em_dia = str(Decimal(total) - Decimal(mais_90))
    linha = dict(CARTEIRA) | {"modalidade": modalidade, "uf": uf, "saldo_total": total,
                              "saldo_em_dia": em_dia, "saldo_1_30": "0", "saldo_31_60": "0",
                              "saldo_61_90": "0", "saldo_mais_90": mais_90}
    conn.execute(f"INSERT INTO serving.posicao_carteira ({', '.join(linha)}) "
                 f"VALUES ({', '.join(['%s'] * len(linha))})", list(linha.values()))


@pytest.fixture
def banco(banco_serving):
    with psycopg.connect(banco_serving, autocommit=True) as admin:
        admin.execute("TRUNCATE serving.posicao_carteira, serving.posicao_contrato")
        yield admin, dsn_papel(banco_serving, "powerbi_reader")


def test_over90_por_modalidade_e_total_ponderados_pelo_saldo(banco):
    admin, dsn = banco
    _carteira(admin, "pessoal", "BA", "1000.00", "100.00")
    _carteira(admin, "pessoal", "SP", "3000.00", "0.00")
    _carteira(admin, "cartao", "BA", "500.00", "250.00")
    admin.execute("INSERT INTO serving.posicao_contrato ({}) VALUES ({})".format(
        ", ".join(POSICAO), ", ".join(["%s"] * len(POSICAO))), list(POSICAO.values()))
    with psycopg.connect(dsn) as conn:
        r = consultas.over90(conn)
    por = {x["modalidade"]: x for x in r["por_modalidade"]}
    # À mão: pessoal 100 / 4000 = 0,025; cartão 250 / 500 = 0,5; total 350 / 4500.
    assert por["pessoal"] == {"modalidade": "pessoal", "saldo_total": "4000.00",
                              "saldo_mais_90": "100.00", "over90": "0.025000",
                              "over90_pct": "2.50"}
    assert por["cartao"]["over90"] == "0.500000"
    assert r["total"]["over90"] == str((Decimal(350) / Decimal(4500)).quantize(consultas.CASAS))
    assert r["total"]["over90_pct"] == "7.78"
    assert r["dia_simulado"] == POSICAO["data_referencia"]
    assert datetime.fromisoformat(r["consultado_em"]) <= datetime.now(UTC)


def test_saldo_zero_da_zero(banco):
    admin, dsn = banco
    _carteira(admin, "consignado", "MG", "0.00", "0.00")
    with psycopg.connect(dsn) as conn:
        r = consultas.over90(conn)
    assert r["por_modalidade"][0]["over90"] == "0.000000"
    assert r["total"]["over90"] == "0.000000"
    assert r["dia_simulado"] is None


def test_carteira_vazia(banco):
    _, dsn = banco
    with psycopg.connect(dsn) as conn:
        r = consultas.over90(conn)
    assert r["por_modalidade"] == []
    assert r["total"]["saldo_total"] == "0"


def test_evidencia_antiga_nao_e_sobrescrita(tmp_path):
    destino = tmp_path / "over90.json"
    destino.write_text("{}")
    novo = consultas.caminho_livre(destino, datetime(2026, 12, 25, 9, 0, tzinfo=UTC))
    assert novo.name == "over90-20261225T090000.json"
