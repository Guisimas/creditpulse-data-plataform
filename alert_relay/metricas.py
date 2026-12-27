"""Métricas e saúde do relay, no padrão do monitor do slot.

O servidor escuta em `0.0.0.0:<porta>` dentro do contêiner (o Prometheus raspa pela rede do
Docker); na máquina a porta só é publicada em `127.0.0.1`.

- `GET /metrics`: séries do relay.
- `GET /health`: 200 com o consumidor ativo e sem publicação falhando há mais de `janela_s`
  (a última bem-sucedida foi há menos de `janela_s`, ou não há nada a publicar); 503 caso contrário.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Counter, Gauge
from prometheus_client.exposition import generate_latest


class Metricas:
    def __init__(self, janela_s: float = 60, relogio: Callable[[], float] = time.monotonic) -> None:
        self.janela_s = janela_s
        self._relogio = relogio
        self.registro = CollectorRegistry()
        self.lidos = Counter("creditpulse_relay_alertas_lidos", "Alertas lidos do tópico",
                             ["tipo"], registry=self.registro)
        self.publicados = Counter("creditpulse_relay_eventos_publicados",
                                  "Eventos publicados no Event Grid", ["tipo_evento"],
                                  registry=self.registro)
        self.falhas = Counter("creditpulse_relay_falhas_publicacao",
                              "Tentativas de publicação que falharam", registry=self.registro)
        self.buffer = Gauge("creditpulse_relay_buffer_alertas",
                            "Alertas FAIXA_ATRASO à espera do resumo", registry=self.registro)
        self.buffer_idade = Gauge("creditpulse_relay_buffer_idade_segundos",
                                  "Idade do alerta mais antigo em buffer", registry=self.registro)
        self.atraso = Gauge("creditpulse_relay_atraso_leitura",
                            "Último offset do tópico menos o confirmado", ["particao"],
                            registry=self.registro)
        self.consumidor_ativo = False
        self._falhando_desde: float | None = None
        self._ultimo_sucesso = relogio()
        self._trava = threading.Lock()

    def publicou(self, tipo_evento: str) -> None:
        self.publicados.labels(tipo_evento=tipo_evento).inc()
        with self._trava:
            self._ultimo_sucesso = self._relogio()
            self._falhando_desde = None

    def falhou(self) -> None:
        self.falhas.inc()
        with self._trava:
            if self._falhando_desde is None:
                self._falhando_desde = self._relogio()

    def saudavel(self) -> bool:
        if not self.consumidor_ativo:
            return False
        with self._trava:
            if self._falhando_desde is None:
                return True  # nada preso para publicar
            return self._relogio() - self._ultimo_sucesso < self.janela_s

    def texto(self) -> bytes:
        return generate_latest(self.registro)


def servidor(metricas: Metricas, porta: int, host: str = "0.0.0.0") -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802 (API do http.server)
            if self.path == "/metrics":
                corpo, tipo, codigo = metricas.texto(), CONTENT_TYPE_LATEST, 200
            elif self.path == "/health":
                ok = metricas.saudavel()
                codigo = 200 if ok else 503
                corpo, tipo = (b"ok" if ok else b"indisponivel"), "text/plain"
            else:
                corpo, tipo, codigo = b"nao encontrado", "text/plain", 404
            self.send_response(codigo)
            self.send_header("Content-Type", tipo)
            self.send_header("Content-Length", str(len(corpo)))
            self.end_headers()
            self.wfile.write(corpo)

        def log_message(self, *args: object) -> None:  # silencia o log de acesso em texto
            return

    return ThreadingHTTPServer((host, porta), Handler)
