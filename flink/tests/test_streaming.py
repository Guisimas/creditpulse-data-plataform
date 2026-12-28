"""Integração da carteira e das transições: captura → validador → posição → carteira → espelho.

Pilha descartável de `flink/tests/conftest.py`, com o histórico reduzido. Os testes rodam em ordem
e compartilham a sessão: retrato reconciliado, um pagamento ao vivo, um contrato que cruza 31 dias
com fechamentos do calendário e, por fim, o reprocessamento completo sem duplicar nada.
"""

from __future__ import annotations

import time
from datetime import date, timedelta
from decimal import Decimal

import pytest

from flink import reconciliar
from flink.tests.conftest import esperar_ate, executar_sql

pytestmark = pytest.mark.lento

JOBS = ["validador", "posicao", "carteira", "espelho"]


def _relatorio(s) -> dict:
    oltp_mod, oltp_status = reconciliar.ler_oltp(s.captura.dsn_admin)
    serv_mod, serv_status, dup = reconciliar.ler_serving(s.dsn_serving_admin)
    return {
        "por_modalidade": reconciliar.comparar_modalidades(oltp_mod, serv_mod),
        "por_status": reconciliar.comparar_status(oltp_status, serv_status),
        "duplicidades": dup,
    }


def _esperar_reconciliado(s, timeout_s: float = 900) -> dict:
    ultimo: dict = {}

    def bate() -> bool:
        ultimo.update(_relatorio(s))
        return not reconciliar.diferencas(ultimo)

    try:
        esperar_ate(bate, timeout_s=timeout_s, passo_s=5)
    except TimeoutError:
        raise AssertionError(f"serving não reconciliou: {reconciliar.diferencas(ultimo)}") from None
    return ultimo


@pytest.fixture(scope="module")
def s(streaming):
    return streaming(JOBS)


def test_retrato_reconcilia_com_diferenca_zero(s):
    rel = _esperar_reconciliado(s)
    assert all(v == 0 for v in rel["duplicidades"].values())
    # Nenhuma transição no retrato: só a linha de base.
    transicoes = executar_sql(s.dsn_serving_admin, "SELECT count(*) FROM serving.transicao_faixa")
    assert transicoes[0][0] == 0


def test_pagamento_aparece_na_posicao_e_na_carteira(s):
    contrato_id, saldo, produto = executar_sql(
        s.captura.dsn_admin,
        "SELECT contrato_id, saldo_devedor, produto_id FROM core.contrato "
        "WHERE status = 'ativo' AND saldo_devedor > 10 ORDER BY contrato_id LIMIT 1")[0]
    novo = saldo - Decimal("10.00")
    [(commit,)] = executar_sql(
        s.captura.dsn_admin,
        "UPDATE core.contrato SET saldo_devedor = %s WHERE contrato_id = %s "
        "RETURNING atualizado_em",
        novo, contrato_id)

    def chegou() -> bool:
        linhas = executar_sql(s.dsn_serving_admin,
                              "SELECT saldo_devedor, atualizado_em FROM serving.posicao_contrato "
                              "WHERE contrato_id = %s", contrato_id)
        return bool(linhas) and linhas[0][0] == novo and linhas[0][1] > commit

    esperar_ate(chegou, timeout_s=120)
    _esperar_reconciliado(s, timeout_s=120)


def test_contrato_que_cruza_31_dias_gera_transicao_no_topico_e_no_serving(s):
    [(ultimo_dia,)] = executar_sql(s.captura.dsn_admin,
                                   "SELECT max(data_referencia) FROM core.calendario_operacional")
    candidatos = executar_sql(
        s.captura.dsn_admin,
        "SELECT p.contrato_id, min(p.data_vencimento) FROM core.parcela p "
        "JOIN core.contrato c USING (contrato_id) "
        "WHERE p.status = 'vencida' AND c.status = 'ativo' GROUP BY p.contrato_id "
        "HAVING %s - min(p.data_vencimento) BETWEEN 20 AND 29 ORDER BY 1 LIMIT 1", ultimo_dia)
    if not candidatos:
        pytest.skip("o histórico reduzido não tem contrato em 1–30 dias com vencida")
    contrato_id, vencimento = candidatos[0]
    alvo: date = vencimento + timedelta(days=31)
    dia = ultimo_dia
    while dia < alvo:
        dia = dia + timedelta(days=1)
        executar_sql(s.captura.dsn_admin,
                     "INSERT INTO core.calendario_operacional (data_referencia) VALUES (%s)", dia)

    def transicao() -> list:
        return executar_sql(
            s.dsn_serving_admin,
            "SELECT faixa_anterior, faixa_nova, data_referencia FROM serving.transicao_faixa "
            "WHERE contrato_id = %s", contrato_id)

    esperar_ate(lambda: bool(transicao()), timeout_s=180)
    assert transicao() == [("1_30", "31_60", alvo)]


def test_evento_retido_sai_depois_de_retomar_sem_trafego_novo(s, tmp_path):
    """ADR 012, decisão 12: um evento que está no estado do validador (à espera do watermark)
    quando o job para com savepoint precisa sair depois da retomada, mesmo sem nenhum evento novo
    no Kafka. Antes, todas as subtarefas da fonte ficavam ociosas e o watermark não andava mais."""
    from flink import operar

    contrato_id, saldo = executar_sql(
        s.captura.dsn_admin,
        "SELECT contrato_id, saldo_devedor FROM core.contrato "
        "WHERE status = 'ativo' AND saldo_devedor > 10 ORDER BY contrato_id DESC LIMIT 1")[0]
    novo = saldo - Decimal("1.00")
    executar_sql(s.captura.dsn_admin,
                 "UPDATE core.contrato SET saldo_devedor = %s WHERE contrato_id = %s",
                 novo, contrato_id)
    # Lido pelo validador e retido no DiaSimulado: o watermark só passa do commit ~30 s depois.
    time.sleep(8)
    api = s.api()
    validador = operar.ativos(api)["validador"]
    savepoint = api.parar_com_savepoint(validador["jid"])
    esperar_ate(lambda: "validador" not in operar.ativos(api), timeout_s=60)
    assert operar.submeter(api, ["validador"], lambda: s.jar(tmp_path),
                           {"validador": savepoint}) == 0

    def chegou() -> bool:
        linhas = executar_sql(s.dsn_serving_admin,
                              "SELECT saldo_devedor FROM serving.posicao_contrato "
                              "WHERE contrato_id = %s", contrato_id)
        return bool(linhas) and linhas[0][0] == novo

    esperar_ate(chegou, timeout_s=180)
    _esperar_reconciliado(s, timeout_s=120)


def test_reprocessar_tudo_reproduz_o_serving_sem_duplicar(s, tmp_path):
    """Jobs cancelados e grupos apagados: a releitura desde o início dá o mesmo serving."""
    from confluent_kafka.admin import AdminClient

    from flink import operar

    listar = ("SELECT contrato_id, faixa_anterior, faixa_nova, data_referencia "
              "FROM serving.transicao_faixa ORDER BY contrato_id, data_referencia")
    antes_transicoes = executar_sql(s.dsn_serving_admin, listar)
    antes = _relatorio(s)
    api = s.api()
    for job in operar.ativos(api).values():
        api.cancelar(job["jid"])
    esperar_ate(lambda: not operar.ativos(api), timeout_s=120)
    admin = AdminClient({"bootstrap.servers": s.captura.bootstrap})
    # Um grupo com membros ainda saindo recusa a remoção (NON_EMPTY_GROUP). Se ela falhasse em
    # silêncio, o job voltaria sem estado mas do offset salvo, e o validador perderia o registro
    # dos contratos antigos (as parcelas deles cairiam no DQ-06). Repete até cada grupo sumir.
    pendentes = [f"flink-{j}" for j in JOBS]
    limite = time.monotonic() + 120
    while pendentes and time.monotonic() < limite:
        falharam = []
        for grupo, futuro in admin.delete_consumer_groups(pendentes).items():
            try:
                futuro.result(timeout=30)
            except Exception as erro:  # noqa: BLE001
                if "GROUP_ID_NOT_FOUND" not in str(erro):
                    falharam.append(grupo)
        pendentes = falharam
        if pendentes:
            time.sleep(5)
    assert not pendentes, f"grupos não removidos: {pendentes}"
    assert operar.submeter(api, JOBS, lambda: s.jar(tmp_path), {}) == 0
    depois = _esperar_reconciliado(s)
    assert depois["por_modalidade"] == antes["por_modalidade"]
    # Sem estado, a posição recomeça pela linha de base: nenhuma transição nova nem repetida.
    assert executar_sql(s.dsn_serving_admin, listar) == antes_transicoes
