"""Separação dos alertas, fechamento dos resumos e offset que pode ser confirmado."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, date, datetime

import pytest

from alert_relay.buffer import Buffer, EventoAlerta, EventoResumo, Lido, data_referencia


def _lido(tipo: str = "FAIXA_ATRASO", dia: str = "2026-03-02", particao: int = 0,
          offset: int = 0, alerta_id: str | None = None, minuto: int = 0) -> Lido:
    metricas = {"data_referencia": dia, "saldo_devedor": "10.00"} if tipo == "FAIXA_ATRASO" \
        else {"qtd_propostas": "8"}
    return Lido({"alerta_id": alerta_id or str(uuid.uuid4()), "tipo": tipo,
                 "metricas": metricas,
                 "detectado_em": datetime(2026, 3, 2, 12, minuto, tzinfo=UTC)},
                particao, offset)


def _logs(capsys) -> list[dict]:
    return [json.loads(linha) for linha in capsys.readouterr().err.splitlines() if linha]


@pytest.mark.parametrize("tipo", ["VELOCITY_CHECK", "CONCENTRACAO"])
def test_rajada_e_concentracao_saem_na_hora(tipo):
    buffer = Buffer()
    lido = _lido(tipo)
    assert buffer.receber(lido, 0) == [EventoAlerta(lido)]
    assert buffer.qtd == 0


def test_faixa_atraso_fica_em_buffer():
    buffer = Buffer()
    assert buffer.receber(_lido(), 0) == []
    assert buffer.qtd == 1
    assert buffer.dias() == [date(2026, 3, 2)]


def test_dia_posterior_fecha_o_resumo_do_anterior():
    buffer = Buffer()
    a, b = _lido(offset=0), _lido(offset=1)
    buffer.receber(a, 0)
    buffer.receber(b, 1)
    (resumo,) = buffer.receber(_lido(dia="2026-03-03", offset=2), 2)
    assert isinstance(resumo, EventoResumo)
    assert resumo.data_referencia == date(2026, 3, 2)
    assert resumo.alerta_ids == (a.alerta_id, b.alerta_id)
    assert resumo.motivo == "dia_posterior"
    assert buffer.dias() == [date(2026, 3, 3)]


def test_silencio_de_6_s_fecha_o_resumo():
    buffer = Buffer(silencio_s=6)
    buffer.receber(_lido(), 0)
    buffer.receber(_lido(), 4)
    assert buffer.vencidos(9.9) == []
    (resumo,) = buffer.vencidos(10)
    assert resumo.motivo == "silencio"
    assert len(resumo.alerta_ids) == 2
    assert buffer.qtd == 0
    assert buffer.vencidos(100) == []


def test_500_alertas_fecham_o_resumo():
    buffer = Buffer(max_alertas=500)
    saidas = [e for i in range(1001) for e in buffer.receber(_lido(offset=i), i * 0.001)]
    assert [len(r.alerta_ids) for r in saidas] == [500, 500]
    assert {r.motivo for r in saidas} == {"tamanho"}
    assert buffer.qtd == 1


def test_releitura_do_mesmo_alerta_nao_duplica_no_buffer():
    buffer = Buffer()
    lido = _lido()
    buffer.receber(lido, 0)
    buffer.receber(Lido(lido.valor, 0, 5), 1)
    assert buffer.qtd == 1


def test_id_do_resumo_e_estavel_para_o_mesmo_conteudo():
    ids = [str(uuid.uuid4()) for _ in range(3)]
    um, outro = Buffer(silencio_s=1), Buffer(silencio_s=1)
    for i, alerta_id in enumerate(ids):
        um.receber(_lido(alerta_id=alerta_id, offset=i), 0)
    for i, alerta_id in enumerate(reversed(ids)):
        outro.receber(_lido(alerta_id=alerta_id, offset=i), 0)
    (a,), (b,) = um.vencidos(5), outro.vencidos(5)
    assert a.id == b.id
    assert uuid.UUID(a.id).version == 5
    tres = Buffer(silencio_s=1)
    tres.receber(_lido(alerta_id=ids[0]), 0)
    assert tres.vencidos(5)[0].id != a.id


def test_horario_do_resumo_e_o_maior_detectado_em():
    buffer = Buffer(silencio_s=1)
    buffer.receber(_lido(minuto=5), 0)
    buffer.receber(_lido(minuto=9), 0)
    buffer.receber(_lido(minuto=7), 0)
    assert buffer.vencidos(2)[0].detectado_em == datetime(2026, 3, 2, 12, 9, tzinfo=UTC)


def test_offset_nunca_passa_do_mais_antigo_em_buffer():
    buffer = Buffer(silencio_s=6)
    buffer.receber(_lido("VELOCITY_CHECK", particao=0, offset=10), 0)
    assert buffer.confirmaveis() == {0: 11}
    buffer.receber(_lido(particao=0, offset=11), 0)
    buffer.receber(_lido(particao=1, offset=40), 0)
    buffer.receber(_lido("VELOCITY_CHECK", particao=0, offset=12), 0)
    buffer.receber(_lido("CONCENTRACAO", particao=1, offset=41), 0)
    assert buffer.confirmaveis() == {0: 11, 1: 40}
    (resumo,) = buffer.vencidos(10)
    assert buffer.confirmaveis(resumo.lidos) == {0: 11, 1: 40}  # ainda não publicado
    assert buffer.confirmaveis() == {0: 13, 1: 42}  # publicado


def test_particao_revogada_sai_do_buffer():
    buffer = Buffer()
    buffer.receber(_lido(particao=0, offset=3), 0)
    buffer.receber(_lido(particao=1, offset=7), 0)
    buffer.esquecer_particoes([1])
    assert buffer.qtd == 1
    assert buffer.confirmaveis() == {0: 3}


def test_idade_do_buffer():
    buffer = Buffer()
    assert buffer.idade_s(5) == 0
    buffer.receber(_lido(), 2)
    buffer.receber(_lido(), 4)
    assert buffer.idade_s(5) == 3


def test_data_referencia_das_metricas_ou_da_deteccao():
    assert data_referencia({"metricas": {"data_referencia": "2026-01-31"}}) == date(2026, 1, 31)
    assert data_referencia({"metricas": {},
                            "detectado_em": datetime(2026, 2, 1, tzinfo=UTC)}) == date(2026, 2, 1)


def test_logs_do_buffer(capsys):
    buffer = Buffer(silencio_s=1)
    a = _lido(offset=0)
    buffer.receber(a, 0)
    (resumo,) = buffer.vencidos(2)
    eventos = _logs(capsys)
    assert [e["evento"] for e in eventos] == ["alerta_lido", "alerta_em_buffer", "resumo_montado"]
    assert eventos[0]["alerta_id"] == a.alerta_id
    assert (eventos[1]["data_referencia"], eventos[1]["qtd_buffer"]) == ("2026-03-02", 1)
    montado = eventos[2]
    assert (montado["data_referencia"], montado["qtd"], montado["alerta_ids"]) \
        == ("2026-03-02", 1, [a.alerta_id])
    assert montado["evento_id"] == resumo.id


def test_tipo_desconhecido_e_ignorado(capsys):
    buffer = Buffer()
    assert buffer.receber(_lido("OUTRO"), 0) == []
    assert "tipo_desconhecido" in [e["evento"] for e in _logs(capsys)]
