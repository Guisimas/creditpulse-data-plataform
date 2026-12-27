"""Partida do relay: `python -m alert_relay`.

Variáveis: `KAFKA_BOOTSTRAP`, `CONTRATOS_REGISTRO`, `EVENTGRID_TOPICO_ENDPOINT`,
`RELAY_SP_TENANT_ID`, `RELAY_SP_CLIENT_ID`, `RELAY_SP_CLIENT_SECRET` e `RELAY_PORTA` (9406).
Sem alguma delas, sai com código 2.
"""

from __future__ import annotations

import os
import signal
import sys
import threading
import time

from alert_relay import config as config_mod
from alert_relay.consumidor import (
    Relay,
    atraso_leitura,
    config_consumidor,
    decodificador,
    esperar_registro,
    esperar_topico,
)
from alert_relay.log_json import Log
from alert_relay.metricas import Metricas, servidor
from alert_relay.publicador import Publicador, cliente_event_grid

OBRIGATORIAS = ("KAFKA_BOOTSTRAP", "CONTRATOS_REGISTRO", "EVENTGRID_TOPICO_ENDPOINT",
                "RELAY_SP_TENANT_ID", "RELAY_SP_CLIENT_ID", "RELAY_SP_CLIENT_SECRET")

log = Log()


def main() -> int:
    from confluent_kafka import Consumer, TopicPartition

    faltando = [nome for nome in OBRIGATORIAS if not os.environ.get(nome)]
    if faltando:
        log.erro("pre_condicao", "variáveis ausentes: rode `make env`", variaveis=faltando)
        return 2
    cfg = config_mod.carregar()
    metricas = Metricas(cfg.janela_saude_s)
    porta = int(os.environ.get("RELAY_PORTA", "9406"))
    http = servidor(metricas, porta)
    threading.Thread(target=http.serve_forever, daemon=True).start()

    if not esperar_registro(os.environ["CONTRATOS_REGISTRO"], cfg.espera_topico_s):
        log.erro("registro_indisponivel", url=os.environ["CONTRATOS_REGISTRO"])
        return 1
    consumidor = Consumer(config_consumidor(os.environ["KAFKA_BOOTSTRAP"], cfg.grupo))
    if not esperar_topico(consumidor, cfg.topico, cfg.espera_topico_s):
        log.erro("topico_indisponivel", topico=cfg.topico)
        return 1

    relay: Relay | None = None

    def parar(*_args: object) -> None:
        if relay is not None:
            relay.ativo = False

    signal.signal(signal.SIGTERM, parar)
    signal.signal(signal.SIGINT, parar)

    publicador = Publicador(
        cliente_event_grid(os.environ["EVENTGRID_TOPICO_ENDPOINT"],
                           os.environ["RELAY_SP_TENANT_ID"], os.environ["RELAY_SP_CLIENT_ID"],
                           os.environ["RELAY_SP_CLIENT_SECRET"]),
        espera_inicial_s=cfg.espera_inicial_s, espera_max_s=cfg.espera_max_s,
        ativo=lambda: relay is not None and relay.ativo,
        ao_publicar=metricas.publicou, ao_falhar=metricas.falhou,
    )

    def confirmar(offsets: dict[int, int]) -> None:
        consumidor.commit(offsets=[TopicPartition(cfg.topico, p, o) for p, o in offsets.items()],
                          asynchronous=False)
        log.info("offset_confirmado", offsets={str(p): o for p, o in offsets.items()})

    relay = Relay(consumidor, decodificador(os.environ["CONTRATOS_REGISTRO"]), publicador,
                  confirmar, cfg, metricas)

    def revogadas(_consumidor, particoes) -> None:
        relay.revogadas([p.partition for p in particoes])

    consumidor.subscribe([cfg.topico], on_revoke=revogadas, on_lost=revogadas)

    def medir_atraso() -> None:
        while relay.ativo:
            atraso_leitura(consumidor, cfg.topico, dict(relay.confirmado), metricas)
            time.sleep(cfg.atraso_intervalo_s)

    medir = threading.Thread(target=medir_atraso, daemon=True)
    try:
        medir.start()
        relay.rodar()
    finally:
        consumidor.close()
        http.shutdown()
        log.info("relay_parado")
    return 0


if __name__ == "__main__":
    sys.exit(main())
