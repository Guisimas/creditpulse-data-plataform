"""Leituras do monitor num Postgres de verdade, com os papéis que ele usa em produção."""

from __future__ import annotations

import uuid
from datetime import UTC, date, datetime, timedelta, timezone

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
        assert ("creditpulse_carga_diaria_concluida_em", "carga_diaria") not in vazio
        assert vazio[("creditpulse_carga_diaria_atrasada",)] == 0
        assert vazio[("creditpulse_envios_alertas", "falhou")] == 0
        with psycopg.connect(banco_serving, autocommit=True) as admin:
            admin.execute(
                "INSERT INTO serving.alerta (alerta_id, tipo, severidade, entidade_tipo, "
                "entidade_id, descricao, metricas, versao_regra, detectado_em) "
                "VALUES (%s, 'CONCENTRACAO', 'ATENCAO', 'segmento', 'pessoal/SP', 'teste', "
                "'{}', 'v1', now())", (uuid.uuid4(),))
            admin.execute(
                "INSERT INTO serving.carga_diaria (execucao_id, dia_real, status, iniciada_em, "
                "concluida_em, data_referencia) VALUES ('t1', %s, 'concluida', now(), now(), %s)",
                (date(2027, 1, 1), date(2027, 1, 1)))
        cheio = _por_nome(coletas.ler_serving(leitor, agora, None))
    assert cheio[("creditpulse_envios_alertas", "pendente")] == 1
    for chave in (("creditpulse_serving_atualizado_em", "alerta"),
                  ("creditpulse_carga_diaria_concluida_em", "carga_diaria")):
        assert abs(cheio[chave] - agora.timestamp()) < 60
    assert cheio[("creditpulse_carga_diaria_ultima_estado", "concluida")] == 1
    assert cheio[("creditpulse_carga_diaria_dias_processados",)] == 0  # sem dia novo


BRT = timezone(timedelta(hours=-3))


def _carga(admin, execucao_id, status, iniciada_em, concluida_em=None):
    admin.execute(
        "INSERT INTO serving.carga_diaria (execucao_id, dia_real, status, iniciada_em, "
        "concluida_em, data_referencia, motivo) VALUES (%s, %s, %s, %s, %s, %s, %s)",
        (execucao_id, iniciada_em.astimezone(BRT).date(), status, iniciada_em, concluida_em,
         date(2025, 6, 30) if status == "concluida" else None,
         "erro" if status == "falhou" else None))


@pytest.mark.parametrize(
    ("cargas", "agora", "inicio", "atrasada"),
    [
        # Execução concluída hoje sem dia novo (nenhuma linha mudou): não dispara.
        ([("a", "concluida", 6)], 9, date(2027, 1, 10), 0),
        # Só falhou ou ainda em andamento hoje: dispara.
        ([("a", "falhou", 5)], 9, date(2027, 1, 10), 1),
        ([("a", "em_andamento", 7)], 9, date(2027, 1, 10), 1),
        # A concluída de ontem não vale para hoje.
        ([("a", "concluida", -18), ("b", "falhou", 5)], 9, date(2027, 1, 10), 1),
        # Antes das 8h de Brasília, ou antes do início da cobrança: não dispara.
        ([("a", "falhou", 5)], 7, date(2027, 1, 10), 0),
        ([("a", "falhou", 5)], 9, date(2027, 1, 11), 0),
        ([("a", "falhou", 5)], 9, None, 0),
    ],
)
def test_carga_atrasada_pela_execucao_concluida(banco_serving, cargas, agora, inicio, atrasada):
    dia = datetime(2027, 1, 10, tzinfo=BRT)
    with psycopg.connect(banco_serving, autocommit=True) as admin:
        admin.execute("TRUNCATE serving.carga_diaria")
        for execucao_id, status, hora in cargas:
            iniciada = dia + timedelta(hours=hora)
            _carga(admin, execucao_id, status, iniciada,
                   iniciada + timedelta(minutes=20) if status == "concluida" else None)
    with coletas.conectar(dsn_papel(banco_serving, "api_reader")) as leitor:
        amostras = _por_nome(coletas.ler_serving(leitor, dia + timedelta(hours=agora), inicio))
    assert amostras[("creditpulse_carga_diaria_atrasada",)] == atrasada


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
