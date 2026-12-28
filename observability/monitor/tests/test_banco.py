"""Leituras do monitor num Postgres de verdade, com os papéis que ele usa em produção."""

from __future__ import annotations

import uuid
from datetime import UTC, date, datetime, timedelta

import psycopg
import pytest

from db.tests.fixtures import dsn_papel
from observability.monitor import coletas


def _por_nome(amostras):
    return {(a.metrica, *a.rotulos): a.valor for a in amostras}


def test_serving_vazio_e_depois_com_alerta_e_carga(banco_serving):
    agora = datetime.now(UTC)
    with coletas.conectar(dsn_papel(banco_serving, "api_reader")) as leitor:
        vazio = _por_nome(coletas.ler_serving(leitor, agora, None))
        assert not [k for k in vazio if k[0] == "creditpulse_serving_atualizado_em"]
        assert ("creditpulse_carga_diaria_concluida_em", "pd_contrato") not in vazio
        assert vazio[("creditpulse_carga_diaria_atrasada",)] == 0
        assert vazio[("creditpulse_envios_alertas", "falhou")] == 0
        with psycopg.connect(banco_serving, autocommit=True) as admin:
            admin.execute(
                "INSERT INTO serving.alerta (alerta_id, tipo, severidade, entidade_tipo, "
                "entidade_id, descricao, metricas, versao_regra, detectado_em) "
                "VALUES (%s, 'CONCENTRACAO', 'ATENCAO', 'segmento', 'pessoal/SP', 'teste', "
                "'{}', 'v1', now())", (uuid.uuid4(),))
            admin.execute(
                "INSERT INTO serving.pd_contrato VALUES (1, %s, 0.1, 'baixo', 'v1', now())",
                (date(2027, 1, 1),))
        cheio = _por_nome(coletas.ler_serving(leitor, agora, None))
    assert cheio[("creditpulse_envios_alertas", "pendente")] == 1
    for chave in (("creditpulse_serving_atualizado_em", "alerta"),
                  ("creditpulse_carga_diaria_concluida_em", "pd_contrato")):
        assert abs(cheio[chave] - agora.timestamp()) < 60


def test_oltp_e_sonda_com_o_papel_do_simulador(banco_migrado):
    with coletas.conectar(dsn_papel(banco_migrado, "simulador")) as conn:
        assert coletas.ler_fonte(conn) == []
        conn.execute("INSERT INTO core.calendario_operacional (data_referencia) "
                     "VALUES ('2026-01-01')")
        (amostra,) = coletas.ler_fonte(conn)
        assert abs(amostra.valor - datetime.now(UTC).timestamp()) < 60
        conn.execute("INSERT INTO monitoramento.sonda_latencia (execucao_id) VALUES (%s)",
                     (str(uuid.uuid4()),))


def test_latencia_ponta_a_ponta_pelo_fechamento(banco_migrado, banco_serving):
    """Um dia fechado no oltp e a posição com aquele dia no serving: uma amostra por contrato."""
    dia = date(2026, 2, 1)
    latencia = coletas.LatenciaPontaAPonta(dsn_papel(banco_migrado, "simulador"),
                                           dsn_papel(banco_serving, "api_reader"))
    assert [a.valor for a in latencia()] == [0], "sem amostra, só a contagem"
    with psycopg.connect(banco_migrado, autocommit=True) as oltp:
        oltp.execute("INSERT INTO core.calendario_operacional (data_referencia) VALUES (%s)",
                     (dia,))
        (fechado_em,) = oltp.execute("SELECT fechado_em FROM core.calendario_operacional "
                                     "WHERE data_referencia = %s", (dia,)).fetchone()
    with psycopg.connect(banco_serving, autocommit=True) as serving:
        serving.execute(
            "INSERT INTO serving.posicao_contrato (contrato_id, cliente_id, modalidade, uf, "
            "safra, saldo_devedor, dias_atraso, faixa_atraso, provisao_estimada, status, "
            "data_referencia, lsn, atualizado_em) VALUES (1, 1, 'pessoal', 'SP', '2026-01', 10, "
            "0, 'em_dia', 0.05, 'ativo', %s, 1, %s)", (dia, fechado_em + timedelta(seconds=4)))
    valores = _por_nome(latencia())
    assert valores[("creditpulse_e2e_amostras",)] == 1
    assert valores[("creditpulse_e2e_latencia_segundos", "0.95")] == pytest.approx(4)
    assert _por_nome(latencia()) == valores, "a mesma linha não conta duas vezes"


def test_conexao_derrubada_volta_na_coleta_seguinte(banco_migrado, banco_serving):
    latencia = coletas.LatenciaPontaAPonta(dsn_papel(banco_migrado, "simulador"),
                                           dsn_papel(banco_serving, "api_reader"))
    latencia()
    latencia._conexoes[1].close()
    latencia._amostrador.medicao.fechamentos[date(2026, 3, 1)] = datetime.now(UTC)
    with pytest.raises(psycopg.Error):
        latencia()
    latencia()
