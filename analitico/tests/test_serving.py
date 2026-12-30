"""Escrita idempotente no `serving` e registro da execução, com o papel `databricks_writer`."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

import psycopg
import pytest

from analitico import serving
from db.tests.fixtures import dsn_papel

D = date(2026, 4, 30)
V1 = "workspace.creditpulse.pd_contrato/1"
PD = [(1, D, Decimal("0.010000"), "baixo", V1), (2, D, Decimal("0.300000"), "alto", V1)]
SAFRA = [("2025-04", "pessoal", 4, 120, Decimal("150000.00"), Decimal("12.5000"),
          Decimal("8.0000"), Decimal("5.2500"))]
ROLL = [("2025-05", "pessoal", "em_dia", "em_dia", 90, Decimal("80000.00"), Decimal("90.0000")),
        ("2025-05", "pessoal", "em_dia", "1_30", 10, Decimal("9000.00"), Decimal("10.0000"))]


@pytest.fixture
def writer(banco_serving):
    with psycopg.connect(banco_serving, autocommit=True) as admin:
        admin.execute("TRUNCATE serving.pd_contrato, serving.safra_mensal, "
                      "serving.roll_rate_mensal, serving.carga_diaria")
    with psycopg.connect(dsn_papel(banco_serving, "databricks_writer")) as conn:
        yield conn


def _carga(conn, execucao_id, linhas, data=D, versao=V1, dias=(date(2026, 4, 1), D)):
    inicio = serving.iniciar(conn, execucao_id)
    return inicio, serving.gravar(conn, execucao_id, inicio, linhas, data, versao, dias)


def _tudo(conn, tabela):
    linhas = conn.execute(f"SELECT * FROM serving.{tabela} ORDER BY 1, 2, 3, 4").fetchall()
    conn.commit()
    return linhas


def test_primeira_carga_insere_e_conclui(writer):
    inicio, contagens = _carga(writer, "r1", {"pd_contrato": PD, "safra_mensal": SAFRA,
                                              "roll_rate_mensal": ROLL})
    assert contagens["pd_contrato"] == {"inseridas": 2, "atualizadas": 0, "intactas": 0,
                                        "apagadas": 0}
    assert contagens["roll_rate_mensal"]["inseridas"] == 2
    assert {r[-1] for r in _tudo(writer, "pd_contrato")} == {inicio}
    registro = writer.execute(
        "SELECT status, concluida_em >= iniciada_em, data_referencia, versao_modelo, "
        "dia_simulado_inicio, dia_simulado_fim, contagens FROM serving.carga_diaria").fetchone()
    assert registro[:6] == ("concluida", True, D, V1, date(2026, 4, 1), D)
    assert registro[6] == contagens


def test_linha_igual_nao_e_tocada_e_mantem_o_horario(writer):
    _carga(writer, "r1", {"pd_contrato": PD, "safra_mensal": SAFRA, "roll_rate_mensal": ROLL})
    antes = {t: _tudo(writer, t) for t in serving.TABELAS_DIARIAS}
    _, contagens = _carga(writer, "r2", {"pd_contrato": PD, "safra_mensal": SAFRA,
                                         "roll_rate_mensal": ROLL})
    for tabela in serving.TABELAS_DIARIAS:
        assert contagens[tabela]["inseridas"] == contagens[tabela]["atualizadas"] == 0
        assert contagens[tabela]["apagadas"] == 0
        assert _tudo(writer, tabela) == antes[tabela]  # horários incluídos


def test_linha_diferente_e_atualizada_com_o_horario_novo(writer):
    _carga(writer, "r1", {"pd_contrato": PD, "safra_mensal": SAFRA})
    mudada = [PD[0], (2, D, Decimal("0.150000"), "medio", V1)]
    inicio, contagens = _carga(writer, "r2", {"pd_contrato": mudada, "safra_mensal": SAFRA})
    assert contagens["pd_contrato"] == {"inseridas": 0, "atualizadas": 1, "intactas": 1,
                                        "apagadas": 0}
    linhas = {r[0]: r for r in _tudo(writer, "pd_contrato")}
    assert linhas[2][2:5] == (Decimal("0.150000"), "medio", V1) and linhas[2][5] == inicio
    assert linhas[1][5] != inicio
    assert contagens["safra_mensal"]["intactas"] == 1


def test_notas_da_data_que_nao_vieram_sao_apagadas(writer):
    outra_data = (9, date(2026, 4, 29), Decimal("0.5"), "alto", V1)
    _carga(writer, "r1", {"pd_contrato": [*PD, outra_data]})
    v2 = "workspace.creditpulse.pd_contrato/2"
    _, contagens = _carga(writer, "r2", {"pd_contrato": [(1, D, Decimal("0.02"), "baixo", v2)]},
                          versao=v2)
    assert contagens["pd_contrato"]["apagadas"] == 1
    restantes = {(r[0], r[1]) for r in _tudo(writer, "pd_contrato")}
    assert restantes == {(1, D), (9, date(2026, 4, 29))}  # outra data fica


def test_erro_no_meio_desfaz_tudo(writer):
    _carga(writer, "r1", {"pd_contrato": PD})
    antes = _tudo(writer, "pd_contrato")
    inicio = serving.iniciar(writer, "r2")
    invalida = [(1, D, Decimal("0.5"), "medio", V1), (2, D, Decimal("1.5"), "alto", V1)]
    with pytest.raises(psycopg.errors.CheckViolation):
        serving.gravar(writer, "r2", inicio, {"safra_mensal": SAFRA, "pd_contrato": invalida},
                       D, V1, None)
    serving.registrar_falha(writer, "r2", "CHECK violado no cliente 12345678901")
    assert _tudo(writer, "pd_contrato") == antes
    assert _tudo(writer, "safra_mensal") == []
    status, motivo = writer.execute(
        "SELECT status, motivo FROM serving.carga_diaria WHERE execucao_id = 'r2'").fetchone()
    assert status == "falhou" and "12345678901" not in motivo


def test_execucao_em_andamento_ha_mais_de_60_min_vira_interrompida(writer, banco_serving):
    serving.iniciar(writer, "morta")
    serving.iniciar(writer, "recente")
    with psycopg.connect(banco_serving, autocommit=True) as admin:
        admin.execute("UPDATE serving.carga_diaria SET iniciada_em = now() - interval '61 min' "
                      "WHERE execucao_id = 'morta'")
    serving.iniciar(writer, "nova")
    estados = dict(writer.execute(
        "SELECT execucao_id, status || coalesce(':' || motivo, '') "
        "FROM serving.carga_diaria").fetchall())
    assert estados == {"morta": "falhou:execução interrompida", "recente": "em_andamento",
                       "nova": "em_andamento"}


def test_ultima_concluida_e_ponto_de_partida(writer):
    assert serving.ultima_concluida(writer) is None
    _carga(writer, "r1", {"safra_mensal": SAFRA}, dias=(date(2026, 4, 1), date(2026, 4, 20)),
           data=date(2026, 4, 20))
    serving.iniciar(writer, "r2")
    serving.registrar_falha(writer, "r2", "sem_modelo_em_uso")
    ultima = serving.ultima_concluida(writer)
    assert ultima.execucao_id == "r1"
    assert ultima.dia_simulado_fim == date(2026, 4, 20)


def test_sem_dia_novo_conclui_sem_mudar_linha(writer):
    _carga(writer, "r1", {"pd_contrato": PD})
    antes = _tudo(writer, "pd_contrato")
    inicio = serving.iniciar(writer, "r2")
    contagens = serving.gravar(writer, "r2", inicio, {}, D, V1, None)
    assert contagens == {}
    assert _tudo(writer, "pd_contrato") == antes
    linha = writer.execute("SELECT status, dia_simulado_inicio FROM serving.carga_diaria "
                           "WHERE execucao_id = 'r2'").fetchone()
    assert linha == ("concluida", None)


def test_repetir_dia_antigo_nao_volta_o_ponto_de_partida(writer):
    _carga(writer, "r1", {"safra_mensal": SAFRA}, dias=(date(2026, 1, 1), D), data=D)
    # Repete um dia antigo (sem ler partição): concluída mais nova, mas de data anterior.
    _carga(writer, "r2", {"safra_mensal": SAFRA}, dias=None, data=date(2026, 2, 15),
           versao="workspace.creditpulse.pd_contrato/2")
    ultima = serving.ultima_concluida(writer)
    assert ultima.execucao_id == "r1" and ultima.data_referencia == D
    assert ultima.ultimo_dia_lido == D and ultima.versao_modelo == V1


def test_recalculo_apaga_a_linha_que_deixou_de_existir_no_grupo(writer):
    outro_mes = ("2025-04", "pessoal", "em_dia", "em_dia", 50, Decimal("1000.00"),
                 Decimal("100.0000"))
    mob_seguinte = ("2025-04", "pessoal", 5, 120, Decimal("150000.00"), Decimal("13.0000"),
                    Decimal("9.0000"), Decimal("6.0000"))
    outra_safra = ("2025-03", "pessoal", 4, 80, Decimal("90000.00"), Decimal("1.0000"),
                   Decimal("0.5000"), Decimal("0.0000"))
    _carga(writer, "r1", {"roll_rate_mensal": [*ROLL, outro_mes],
                          "safra_mensal": [*SAFRA, mob_seguinte, outra_safra]})
    # O contrato que ia para 1_30 em maio foi curado: a origem em_dia de maio vai toda a em_dia.
    curado = [("2025-05", "pessoal", "em_dia", "em_dia", 100, Decimal("89000.00"),
               Decimal("100.0000"))]
    _, contagens = _carga(writer, "r2", {"roll_rate_mensal": curado, "safra_mensal": SAFRA})
    assert contagens["roll_rate_mensal"]["apagadas"] == 1
    (soma,) = writer.execute(
        "SELECT sum(pct) FROM serving.roll_rate_mensal WHERE mes_referencia = '2025-05' "
        "AND modalidade = 'pessoal' AND faixa_origem = 'em_dia'").fetchone()
    assert soma == Decimal("100.0000")
    meses = {r[0] for r in _tudo(writer, "roll_rate_mensal")}
    assert meses == {"2025-04", "2025-05"}  # o mês que não veio fica como estava
    # Safra: MOBs depois do maior recalculado e outras safras não são apagados.
    assert contagens["safra_mensal"]["apagadas"] == 0
    assert {(r[0], r[2]) for r in _tudo(writer, "safra_mensal")} == {
        ("2025-03", 4), ("2025-04", 4), ("2025-04", 5)}
    _, contagens = _carga(writer, "r3", {"safra_mensal": [mob_seguinte]})
    assert contagens["safra_mensal"]["apagadas"] == 1  # o MOB 4 da 2025-04 não veio
