"""Conferências do analítico com OLTP e serving em contêiner."""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace

import psycopg
import pytest

from analitico import conferir
from analitico.calendario import somar_meses
from db.tests.casos_constraints import Ctx, base, gerar_cpf, inserir
from db.tests.fixtures import dsn_papel

CONTRATACAO = date(2025, 1, 10)
V1 = "workspace.creditpulse.pd_contrato/1"
# Safra 2025-01 do consignado: 30 contratos de 1.000, 3 nunca pagam a parcela 1 (10/02).
# Passam de 30 dias em 13/03 (MOB 2), de 60 em 12/04 (MOB 3) e de 90 em 12/05 (MOB 4).
OVER = {m: (Decimal("10.0000") if m >= 2 else Decimal("0"),
            Decimal("10.0000") if m >= 3 else Decimal("0"),
            Decimal("10.0000") if m >= 4 else Decimal("0")) for m in range(7)}


@pytest.fixture(scope="module")
def oltp(banco_migrado):
    with psycopg.connect(banco_migrado) as conn:
        ctx = Ctx(conn=conn, hoje=CONTRATACAO, agora=datetime(2025, 1, 10, 12))
        for i in range(30):
            cliente = base("cliente", ctx) | {"cpf": gerar_cpf(810_000_000 + i)}
            ctx.cliente_id = inserir(conn, "cliente", cliente, "cliente_id")
            proposta = base("proposta", ctx) | {"status": "aprovada",
                                                "decidido_em": ctx.agora}
            ctx_contrato = base("contrato", ctx) | {
                "proposta_id": inserir(conn, "proposta", proposta, "proposta_id"),
                "prazo_meses": 6}
            contrato_id = inserir(conn, "contrato", ctx_contrato, "contrato_id")
            for numero in range(1, 7):
                vencimento = somar_meses(CONTRATACAO, numero)
                paga = not (i < 3 and numero == 1)
                inserir(conn, "parcela", {
                    "contrato_id": contrato_id, "numero": numero, "data_vencimento": vencimento,
                    "valor_parcela": Decimal("170.00"),
                    "valor_pago": Decimal("170.00") if paga else Decimal("0.00"),
                    "status": "paga" if paga else "vencida",
                    "data_pagamento": vencimento if paga else None})
        conn.commit()
    return banco_migrado


@pytest.fixture
def serving(banco_serving):
    with psycopg.connect(banco_serving, autocommit=True) as admin:
        admin.execute("TRUNCATE serving.pd_contrato, serving.safra_mensal, "
                      "serving.roll_rate_mensal, serving.carga_diaria")
        agora = datetime(2026, 12, 29, 5)
        for mob, (o30, o60, o90) in OVER.items():
            admin.execute("INSERT INTO serving.safra_mensal VALUES "
                          "('2025-01', 'consignado', %s, 30, 30000.00, %s, %s, %s, %s)",
                          (mob, o30, o60, o90, agora))
        # Uma safra com só 5 MOBs: fora do sorteio.
        for mob in range(5):
            admin.execute("INSERT INTO serving.safra_mensal VALUES "
                          "('2025-08', 'pessoal', %s, 40, 50000.00, 0, 0, 0, %s)", (mob, agora))
        for destino, qtd, pct in (("em_dia", 2, "33.3333"), ("1_30", 1, "33.3333"),
                                  ("liquidado", 1, "33.3334")):
            admin.execute("INSERT INTO serving.roll_rate_mensal VALUES "
                          "('2025-03', 'consignado', 'em_dia', %s, %s, 100.00, %s, %s)",
                          (destino, qtd, Decimal(pct), agora))
        admin.execute("INSERT INTO serving.pd_contrato VALUES (1, %s, 0.1, 'medio', %s, %s)",
                      (date(2025, 6, 30), V1, agora))
    return banco_serving


def _rodar(argv, serving, oltp=None, cliente=None):
    return conferir.executar(argv, dsn_serving=dsn_papel(serving, "powerbi_reader"),
                             dsn_oltp=oltp, cliente=cliente)


def test_over90_do_serving_bate_com_o_oltp(serving, oltp, tmp_path):
    saida = tmp_path / "safra.json"
    assert _rodar(["safra", "--safras", "3", "--semente", "7", "--saida", str(saida)],
                  serving, oltp) == 0
    relatorio = json.loads(saida.read_text(encoding="utf-8"))
    assert relatorio["safras"] == [["2025-01", "consignado"]]
    assert [linha["over90_oltp"] for linha in relatorio["linhas"]] == [
        "0.0000"] * 4 + ["10.0000"] * 3
    assert "cpf" not in saida.read_text(encoding="utf-8").lower()
    # Nunca sobrescreve.
    assert _rodar(["safra", "--saida", str(saida)], serving, oltp) == 2


def test_over90_adulterado_diverge(serving, oltp):
    with psycopg.connect(serving, autocommit=True) as admin:
        admin.execute("UPDATE serving.safra_mensal SET over90_pct = 9.9999 "
                      "WHERE safra = '2025-01' AND mob = 5")
    assert _rodar(["safra", "--semente", "1"], serving, oltp) == 1


def test_sorteio_reprodutivel_pela_semente(serving):
    with psycopg.connect(serving, autocommit=True) as admin:
        for safra in ("2025-02", "2025-03", "2025-04", "2025-05"):
            for mob in range(6):
                admin.execute("INSERT INTO serving.safra_mensal VALUES "
                              "(%s, 'cartao', %s, 30, 30000.00, 0, 0, 0, now())", (safra, mob))
    with psycopg.connect(dsn_papel(serving, "powerbi_reader")) as conn:
        a = conferir.sortear_safras(conn, 2, 42)
        assert a == conferir.sortear_safras(conn, 2, 42)
        assert len(a) == 2 and ("2025-08", "pessoal") not in a
        sorteios = {tuple(conferir.sortear_safras(conn, 2, s)) for s in range(20)}
        assert len(sorteios) > 1


def test_soma_do_roll_rate_e_adulteracao(serving):
    assert _rodar(["roll-rate"], serving) == 0
    with psycopg.connect(serving, autocommit=True) as admin:
        admin.execute("UPDATE serving.roll_rate_mensal SET pct = 33.3335 "
                      "WHERE faixa_destino = 'liquidado'")
    assert _rodar(["roll-rate"], serving) == 1


class ClienteModelos:
    def __init__(self, versoes):
        self.model_versions = SimpleNamespace(
            list=lambda full_name: [SimpleNamespace(version=v) for v in versoes])


def test_versao_do_pd_registrada(serving):
    assert _rodar(["pd"], serving, cliente=ClienteModelos(["1", "2"])) == 0
    assert _rodar(["pd"], serving, cliente=ClienteModelos(["2"])) == 1


def test_retrato_e_comparacao_com_todas_as_colunas(serving, tmp_path):
    a, b = tmp_path / "a.json", tmp_path / "b.json"
    assert _rodar(["retrato", "--saida", str(a)], serving) == 0
    retrato = json.loads(a.read_text(encoding="utf-8"))
    assert len(retrato["pd_contrato"][0]) == 6  # horário incluído
    assert len(retrato["safra_mensal"]) == 12
    assert conferir.executar(["comparar", "--a", str(a), "--b", str(a)]) == 0
    # Só o horário muda: a comparação acusa.
    with psycopg.connect(serving, autocommit=True) as admin:
        admin.execute("UPDATE serving.pd_contrato SET escorado_em = escorado_em + %s",
                      (timedelta(seconds=1),))
    assert _rodar(["retrato", "--saida", str(b)], serving) == 0
    assert conferir.executar(["comparar", "--a", str(a), "--b", str(b)]) == 1
