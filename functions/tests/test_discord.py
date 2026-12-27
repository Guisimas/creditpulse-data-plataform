"""Cliente do webhook do Discord contra um servidor HTTP local: tentativas, limite de taxa e
orçamento. As esperas são registradas, não dormidas."""

from __future__ import annotations

import json
import logging
import threading
from collections.abc import Iterator
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import httpx
import pytest

import discord
import registro

CORPO = {"username": "CreditPulse", "embeds": [{"title": "t"}]}


class Servidor:
    """Responde em ordem as respostas programadas; a última se repete."""

    def __init__(self) -> None:
        self.respostas: list[tuple[int, dict | str | None, float]] = []
        self.pedidos: list[dict] = []
        self._httpd = ThreadingHTTPServer(("127.0.0.1", 0), self._manipulador())
        self.url = f"http://127.0.0.1:{self._httpd.server_port}/api/webhooks/1/token-falso"
        threading.Thread(target=self._httpd.serve_forever, daemon=True).start()

    def _manipulador(self):
        servidor = self

        class Manipulador(BaseHTTPRequestHandler):
            def log_message(self, *args):  # silencia o log do http.server
                pass

            def do_POST(self):  # noqa: N802 - nome exigido pelo http.server
                tamanho = int(self.headers.get("content-length", 0))
                servidor.pedidos.append({"caminho": self.path,
                                         "corpo": json.loads(self.rfile.read(tamanho))})
                indice = min(len(servidor.pedidos), len(servidor.respostas)) - 1
                status, corpo, atraso = servidor.respostas[indice]
                if atraso:
                    threading.Event().wait(atraso)
                dados = (json.dumps(corpo) if isinstance(corpo, dict) else (corpo or "")).encode()
                try:
                    self.send_response(status)
                    self.send_header("content-type", "application/json")
                    self.send_header("content-length", str(len(dados)))
                    self.end_headers()
                    self.wfile.write(dados)
                except OSError:
                    pass

        return Manipulador

    def fechar(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()


@pytest.fixture
def servidor() -> Iterator[Servidor]:
    s = Servidor()
    yield s
    s.fechar()


class Relogio:
    def __init__(self) -> None:
        self.agora = 0.0
        self.esperas: list[float] = []

    def __call__(self) -> float:
        return self.agora

    def dormir(self, segundos: float) -> None:
        self.esperas.append(segundos)
        self.agora += segundos


def _enviar(servidor: Servidor, relogio: Relogio | None = None, **extra) -> discord.Resultado:
    relogio = relogio or Relogio()
    return discord.enviar(servidor.url, CORPO, dormir=relogio.dormir, relogio=relogio, **extra)


MENSAGEM = {"id": "1189234567890123456", "timestamp": "2026-01-05T18:01:31.123000+00:00"}


def test_200_com_wait_devolve_id_e_horario(servidor):
    servidor.respostas = [(200, MENSAGEM, 0)]
    resultado = _enviar(servidor)
    assert resultado.enviado
    assert resultado.mensagem_id == "1189234567890123456"
    assert resultado.enviado_em == datetime(2026, 1, 5, 18, 1, 31, 123000, tzinfo=UTC)
    assert resultado.tentativas == 1
    assert servidor.pedidos[0]["caminho"].endswith("?wait=true")
    assert servidor.pedidos[0]["corpo"] == CORPO


def test_429_espera_o_retry_after(servidor):
    servidor.respostas = [(429, {"retry_after": 1.5}, 0), (200, MENSAGEM, 0)]
    relogio = Relogio()
    resultado = _enviar(servidor, relogio)
    assert resultado.enviado
    assert relogio.esperas == [1.5]
    assert len(servidor.pedidos) == 2


def test_429_espera_no_maximo_10_s(servidor):
    servidor.respostas = [(429, {"retry_after": 60}, 0), (200, MENSAGEM, 0)]
    relogio = Relogio()
    assert _enviar(servidor, relogio).enviado
    assert relogio.esperas == [10.0]


def test_5xx_tenta_3_vezes_com_1_2_e_4_s(servidor):
    servidor.respostas = [(503, None, 0)]
    relogio = Relogio()
    resultado = _enviar(servidor, relogio)
    assert resultado.situacao == "falhou"
    assert resultado.motivo == "http_503"
    assert relogio.esperas == [1.0, 2.0, 4.0]
    assert len(servidor.pedidos) == 4
    assert resultado.tentativas == 4


def test_5xx_seguido_de_sucesso(servidor):
    servidor.respostas = [(500, None, 0), (502, None, 0), (200, MENSAGEM, 0)]
    relogio = Relogio()
    assert _enviar(servidor, relogio).enviado
    assert relogio.esperas == [1.0, 2.0]


@pytest.mark.parametrize("status", [400, 401, 403, 404])
def test_4xx_falha_sem_nova_tentativa(servidor, status):
    servidor.respostas = [(status, {"message": "erro"}, 0)]
    relogio = Relogio()
    resultado = _enviar(servidor, relogio)
    assert resultado.situacao == "falhou"
    assert resultado.motivo == f"http_{status}"
    assert relogio.esperas == []
    assert len(servidor.pedidos) == 1


def test_tempo_esgotado_depois_do_envio_e_incerto(servidor, monkeypatch):
    monkeypatch.setattr(discord, "TEMPO_LIMITE_S", 0.3)
    servidor.respostas = [(200, MENSAGEM, 1.0)]
    resultado = _enviar(servidor)
    assert resultado.situacao == "incerto"
    assert resultado.motivo == "envio_incerto"
    assert len(servidor.pedidos) == 1  # nunca reenvia o que talvez tenha saído


def test_resposta_2xx_sem_id_e_incerta(servidor):
    servidor.respostas = [(204, None, 0)]
    resultado = _enviar(servidor)
    assert resultado.situacao == "incerto"
    assert len(servidor.pedidos) == 1


def test_conexao_recusada_antes_do_envio_tenta_de_novo():
    relogio = Relogio()
    resultado = discord.enviar("http://127.0.0.1:9/api/webhooks/1/x", CORPO,
                               dormir=relogio.dormir, relogio=relogio)
    assert resultado.situacao == "falhou"
    assert resultado.motivo == "conexao_recusada"
    assert relogio.esperas == [1.0, 2.0, 4.0]


def test_orcamento_de_25_s(servidor):
    servidor.respostas = [(429, {"retry_after": 9}, 0)]
    relogio = Relogio()
    resultado = _enviar(servidor, relogio)
    assert resultado.situacao == "falhou"
    assert resultado.motivo == "orcamento_esgotado"
    assert sum(relogio.esperas) <= discord.ORCAMENTO_S
    assert relogio.esperas == [9.0, 9.0]


def test_cliente_injetado_nao_e_fechado(servidor):
    servidor.respostas = [(200, MENSAGEM, 0)]
    with httpx.Client() as cliente:
        assert _enviar(servidor, cliente=cliente).enviado
        assert not cliente.is_closed


def test_url_do_webhook_nao_aparece_nos_logs(servidor, caplog):
    registro.configurar_logs()
    servidor.respostas = [(500, None, 0), (200, MENSAGEM, 0)]
    caplog.set_level(logging.DEBUG)
    _enviar(servidor)
    url = "https://discord.com/api/webhooks/123/segredo"
    logging.getLogger("httpx").warning("pedido para %s", url)
    logging.getLogger("qualquer").error(f"falhou {url}")
    registro.Log().erro("teste", f"falhou {url}", detalhe=url)
    texto = "\n".join(r.getMessage() for r in caplog.records)
    assert "segredo" not in texto
    assert "token-falso" not in texto
    assert "<webhook>" in texto
    assert not [r for r in caplog.records if r.name in ("httpx", "httpcore")
                and r.levelno < logging.WARNING]
