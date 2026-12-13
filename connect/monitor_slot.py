"""Monitor do slot de replicação (FR-013, SC-007; research C7).

Serviço da stack (`monitor-slot`): a cada `MONITOR_INTERVALO_S` (padrão 30 s) mede o slot com o
papel `debezium`, registra `slot_medido` em log JSON e expõe na porta `MONITOR_PORTA` (9405):

- `GET /metrics`: `creditpulse_slot_retido_bytes`, `creditpulse_slot_ativo`,
  `creditpulse_slot_existe` (formato Prometheus);
- `GET /health`: `ok` (200) enquanto a última medição deu certo; 503 caso contrário.

Emite `slot_perto_do_limite` (aviso) a partir de 768 MiB e `slot_acima_do_limite` (erro) acima de
1 GiB. Não remove o slot: a remoção abriria uma lacuna; o procedimento manual está no README.
"""

from __future__ import annotations

import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Gauge, generate_latest

from connect import slot as slot_mod
from connect.log_json import Log

log = Log("connect")


class Monitor:
    def __init__(self, dsn: str, registro: CollectorRegistry | None = None) -> None:
        self.dsn = dsn
        self.registro = registro or CollectorRegistry()
        self.retido = Gauge("creditpulse_slot_retido_bytes",
                            "WAL retido pelo slot creditpulse_slot (bytes)",
                            registry=self.registro)
        self.ativo = Gauge("creditpulse_slot_ativo", "1 se o slot tem conexão de replicação",
                           registry=self.registro)
        self.existe = Gauge("creditpulse_slot_existe", "1 se o slot existe",
                            registry=self.registro)
        self.saudavel = False

    def registrar(self, estado: slot_mod.EstadoSlot) -> str:
        """Atualiza as métricas e os logs; devolve a classificação (`ok`, `aviso`, `erro`)."""
        self.retido.set(estado.retido_bytes)
        self.ativo.set(1 if estado.ativo else 0)
        self.existe.set(1 if estado.existe else 0)
        log.info("slot_medido", retido_bytes=estado.retido_bytes, ativo=estado.ativo,
                 existe=estado.existe, confirmed_flush_lsn=estado.confirmed_flush_lsn,
                 limite_aviso_bytes=slot_mod.LIMITE_AVISO,
                 limite_erro_bytes=slot_mod.LIMITE_ERRO)
        nivel = slot_mod.classificar(estado.retido_bytes)
        if nivel == "aviso":
            log.aviso("slot_perto_do_limite", "o slot está retendo WAL: veja o procedimento no "
                      "README", retido_bytes=estado.retido_bytes,
                      limite_bytes=slot_mod.LIMITE_AVISO)
        elif nivel == "erro":
            log.erro("slot_acima_do_limite", "o slot passou de 1 GiB: siga o procedimento do "
                     "README agora", retido_bytes=estado.retido_bytes,
                     limite_bytes=slot_mod.LIMITE_ERRO)
        return nivel

    def medir_uma_vez(self) -> None:
        try:
            self.registrar(slot_mod.medir(self.dsn))
            self.saudavel = True
        except Exception as erro:  # banco fora do ar: segue tentando
            self.saudavel = False
            log.erro("slot_medicao_falhou", f"{type(erro).__name__}: {erro}"[:300])

    def metricas(self) -> bytes:
        return generate_latest(self.registro)


def servidor(monitor: Monitor, porta: int) -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802 (API do http.server)
            if self.path == "/metrics":
                corpo, tipo, codigo = monitor.metricas(), CONTENT_TYPE_LATEST, 200
            elif self.path == "/health":
                codigo = 200 if monitor.saudavel else 503
                corpo, tipo = (b"ok" if monitor.saudavel else b"sem medicao"), "text/plain"
            else:
                corpo, tipo, codigo = b"nao encontrado", "text/plain", 404
            self.send_response(codigo)
            self.send_header("Content-Type", tipo)
            self.send_header("Content-Length", str(len(corpo)))
            self.end_headers()
            self.wfile.write(corpo)

        def log_message(self, *args: object) -> None:  # silencia o log de acesso em texto
            return

    return ThreadingHTTPServer(("0.0.0.0", porta), Handler)


def main() -> int:
    from db.conexao import PreCondicao, dsn_debezium

    try:
        dsn = dsn_debezium()
    except PreCondicao as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    intervalo = float(os.environ.get("MONITOR_INTERVALO_S", "30"))
    porta = int(os.environ.get("MONITOR_PORTA", "9405"))
    monitor = Monitor(dsn)
    http = servidor(monitor, porta)
    threading.Thread(target=http.serve_forever, daemon=True).start()
    log.info("monitor_iniciado", porta=porta, intervalo_s=intervalo, slot=slot_mod.SLOT)
    try:
        while True:
            monitor.medir_uma_vez()
            time.sleep(intervalo)
    except KeyboardInterrupt:
        return 0
    finally:
        http.shutdown()


if __name__ == "__main__":
    sys.exit(main())
