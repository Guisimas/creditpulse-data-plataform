"""CloudEvents, tentativas sem avançar o offset, logs e métricas do relay."""

from __future__ import annotations

import json
import urllib.error
import urllib.request
import uuid
from datetime import UTC, date, datetime
from threading import Thread

import pytest

from alert_relay.buffer import EventoAlerta, EventoResumo, Lido
from alert_relay.config import Config, carregar
from alert_relay.consumidor import Relay, config_consumidor
from alert_relay.metricas import Metricas, servidor
from alert_relay.publicador import Publicador, cloud_event

DETECTADO = datetime(2026, 3, 2, 12, 0, 1, 500000, tzinfo=UTC)


def _lido(tipo: str = "VELOCITY_CHECK", particao: int = 0, offset: int = 0,
          dia: str = "2026-03-02") -> Lido:
    metricas = {"data_referencia": dia} if tipo == "FAIXA_ATRASO" else {}
    return Lido({"alerta_id": str(uuid.uuid4()), "tipo": tipo, "metricas": metricas,
                 "detectado_em": DETECTADO}, particao, offset)


def _logs(capsys) -> list[dict]:
    return [json.loads(linha) for linha in capsys.readouterr().err.splitlines() if linha]


class EventGridFalso:
    def __init__(self, falhas: int = 0) -> None:
        self.falhas = falhas
        self.recebidos: list[dict] = []

    def __call__(self, eventos) -> None:
        if self.falhas:
            self.falhas -= 1
            raise ConnectionError("event grid fora")
        self.recebidos.extend(eventos)


# ---------------------------------------------------------------- formato


def test_cloud_event_do_alerta_individual():
    lido = _lido()
    corpo = cloud_event(EventoAlerta(lido))
    assert corpo == {
        "specversion": "1.0",
        "type": "br.creditpulse.alerta.v1",
        "source": "/creditpulse/alert-relay",
        "id": lido.alerta_id,
        "time": "2026-03-02T12:00:01.500000Z",
        "datacontenttype": "application/json",
        "data": {"alerta_id": lido.alerta_id, "tipo": "VELOCITY_CHECK", "reenvio": False},
    }


def test_cloud_event_do_resumo():
    ids = (str(uuid.uuid4()), str(uuid.uuid4()))
    resumo = EventoResumo(date(2026, 3, 2), ids, DETECTADO, "silencio")
    corpo = cloud_event(resumo, reenvio=True)
    assert corpo["type"] == "br.creditpulse.alerta.resumo.v1"
    assert corpo["id"] == resumo.id
    assert corpo["time"] == "2026-03-02T12:00:01.500000Z"
    assert corpo["data"] == {"data_referencia": "2026-03-02", "alerta_ids": list(ids),
                             "reenvio": True}


def test_incluir_incertos_so_aparece_quando_pedido():
    assert "incluir_incertos" not in cloud_event(EventoAlerta(_lido()), reenvio=True)["data"]
    assert cloud_event(EventoAlerta(_lido()), reenvio=True,
                       incluir_incertos=True)["data"]["incluir_incertos"] is True


# ---------------------------------------------------------------- tentativas


def test_event_grid_fora_tenta_de_novo_com_espera_crescente_ate_30_s(capsys):
    grade = EventGridFalso(falhas=7)
    esperas: list[float] = []
    publicador = Publicador(grade, dormir=esperas.append)
    lido = _lido()
    assert publicador.publicar(EventoAlerta(lido))
    assert esperas == [1, 2, 4, 8, 16, 30, 30]
    assert len(grade.recebidos) == 1
    eventos = _logs(capsys)
    falhas = [e for e in eventos if e["evento"] == "falha_publicacao"]
    assert len(falhas) == 7 and all(f["alerta_id"] == lido.alerta_id for f in falhas)
    (publicado,) = [e for e in eventos if e["evento"] == "alerta_publicado"]
    assert publicado["alerta_id"] == lido.alerta_id and publicado["tentativas"] == 8


def test_publicacao_para_quando_o_relay_para():
    publicador = Publicador(EventGridFalso(falhas=99), dormir=lambda s: None,
                            ativo=lambda: False)
    assert publicador.publicar(EventoAlerta(_lido())) is False


def test_log_do_resumo_publicado(capsys):
    publicador = Publicador(EventGridFalso())
    resumo = EventoResumo(date(2026, 3, 2), ("a", "b"), DETECTADO, "silencio")
    publicador.publicar(resumo)
    (publicado,) = [e for e in _logs(capsys) if e["evento"] == "resumo_publicado"]
    assert publicado["resumo"] == {"data_referencia": "2026-03-02", "qtd": 2}


class ConsumidorFalso:
    def __init__(self, lidos: list[Lido]) -> None:
        self.fila = list(lidos)

    def poll(self, timeout):
        if not self.fila:
            return None
        lido = self.fila.pop(0)
        return _Msg(lido)

    def commit(self, offsets, asynchronous):  # pragma: no cover - o relay usa `confirmar`
        raise AssertionError


class _Msg:
    def __init__(self, lido: Lido) -> None:
        self.lido = lido

    def error(self):
        return None

    def value(self):
        return b"x"

    def partition(self):
        return self.lido.particao

    def offset(self):
        return self.lido.offset


def _relay(lidos, grade, relogio, confirmados, **cfg):
    fila = list(lidos)

    def decodificar(_dados):
        return dict(fila.pop(0).valor)

    metricas = Metricas(relogio=relogio)
    publicador = Publicador(grade, dormir=lambda s: relogio.avancar(s),
                            ao_publicar=metricas.publicou, ao_falhar=metricas.falhou)
    return Relay(ConsumidorFalso(lidos), decodificar, publicador, confirmados.append,
                 Config(**cfg), metricas, relogio=relogio)


class Relogio:
    def __init__(self) -> None:
        self.agora = 0.0

    def __call__(self) -> float:
        return self.agora

    def avancar(self, s: float) -> None:
        self.agora += s


def test_offset_so_e_confirmado_depois_da_publicacao():
    relogio = Relogio()
    confirmados: list[dict] = []
    grade = EventGridFalso(falhas=3)
    lidos = [_lido(offset=0), _lido("FAIXA_ATRASO", offset=1), _lido(offset=2)]
    relay = _relay(lidos, grade, relogio, confirmados)
    relay.passo()
    assert len(grade.recebidos) == 1  # publicou depois de 3 falhas
    assert confirmados == [{0: 1}]
    relay.passo()
    relay.passo()
    assert confirmados == [{0: 1}]  # o FAIXA_ATRASO em buffer segura o offset em 1
    relogio.avancar(10)
    relay.passo()
    assert [e["type"] for e in grade.recebidos][-1] == "br.creditpulse.alerta.resumo.v1"
    assert confirmados[-1] == {0: 3}
    assert relay.metricas.lidos.labels(tipo="FAIXA_ATRASO")._value.get() == 1
    assert relay.metricas.publicados.labels(tipo_evento="resumo")._value.get() == 1
    assert relay.metricas.falhas._value.get() == 3


def test_relay_parado_no_meio_da_publicacao_nao_confirma():
    relogio = Relogio()
    confirmados: list[dict] = []
    relay = _relay([_lido(offset=0)], EventGridFalso(falhas=99), relogio, confirmados)
    relay.publicador._ativo = lambda: False
    assert relay.passo() is False
    assert confirmados == []


def test_configuracao_do_consumidor():
    cfg = config_consumidor("redpanda:9092", "alert-relay")
    assert cfg["isolation.level"] == "read_committed"
    assert cfg["enable.auto.commit"] is False
    assert cfg["group.id"] == "alert-relay"


def test_config_toml():
    cfg = carregar()
    assert (cfg.topico, cfg.grupo) == ("credito.alerta.v1", "alert-relay")
    assert (cfg.silencio_s, cfg.max_alertas) == (6, 500)
    assert cfg.espera_max_s == 30
    assert cfg.janela_saude_s == 60


# ---------------------------------------------------------------- métricas e saúde


def test_saude():
    relogio = Relogio()
    metricas = Metricas(janela_s=60, relogio=relogio)
    assert not metricas.saudavel()  # consumidor ainda não ativo
    metricas.consumidor_ativo = True
    assert metricas.saudavel()  # nada a publicar
    relogio.avancar(120)
    assert metricas.saudavel()  # quieto, mas sem nada preso
    metricas.falhou()
    assert not metricas.saudavel()  # falhando e o último sucesso foi há mais de 60 s
    metricas.publicou("alerta")
    assert metricas.saudavel()
    metricas.falhou()
    relogio.avancar(59)
    assert metricas.saudavel()  # falhando, mas dentro da janela
    relogio.avancar(2)
    assert not metricas.saudavel()


@pytest.fixture
def http():
    relogio = Relogio()
    metricas = Metricas(relogio=relogio)
    srv = servidor(metricas, 0, host="127.0.0.1")
    Thread(target=srv.serve_forever, daemon=True).start()
    yield metricas, relogio, f"http://127.0.0.1:{srv.server_port}"
    srv.shutdown()
    srv.server_close()


def _get(url: str) -> tuple[int, str]:
    try:
        with urllib.request.urlopen(url, timeout=5) as resposta:
            return resposta.status, resposta.read().decode()
    except urllib.error.HTTPError as erro:
        return erro.code, erro.read().decode()


def test_metrics_e_health_pela_http(http):
    metricas, relogio, base = http
    metricas.lidos.labels(tipo="VELOCITY_CHECK").inc()
    metricas.publicou("alerta")
    metricas.publicou("resumo")
    metricas.falhou()
    metricas.buffer.set(3)
    metricas.buffer_idade.set(4.5)
    metricas.atraso.labels(particao="0").set(7)
    codigo, texto = _get(f"{base}/metrics")
    assert codigo == 200
    for serie in ('creditpulse_relay_alertas_lidos_total{tipo="VELOCITY_CHECK"} 1.0',
                  'creditpulse_relay_eventos_publicados_total{tipo_evento="alerta"} 1.0',
                  'creditpulse_relay_eventos_publicados_total{tipo_evento="resumo"} 1.0',
                  "creditpulse_relay_falhas_publicacao_total 1.0",
                  "creditpulse_relay_buffer_alertas 3.0",
                  "creditpulse_relay_buffer_idade_segundos 4.5",
                  'creditpulse_relay_atraso_leitura{particao="0"} 7.0'):
        assert serie in texto
    assert _get(f"{base}/health")[0] == 503  # consumidor não ativo
    metricas.consumidor_ativo = True
    assert _get(f"{base}/health") == (200, "ok")
    relogio.avancar(61)
    assert _get(f"{base}/health")[0] == 503  # falha pendente há mais de 60 s
    assert _get(f"{base}/outro")[0] == 404
