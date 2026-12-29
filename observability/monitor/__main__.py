"""Serviço `monitor-saude`: publica as métricas que os outros componentes não têm.

Uso: python -m observability.monitor

- `GET /metrics` (porta `SAUDE_PORTA`, 9407): as séries de `observability/monitor/metricas.py`;
- `GET /health`: 200 se algum laço rodou nos últimos 60 s, mesmo com o banco fora. A falha de uma
  fonte aparece em `creditpulse_saude_coleta_ok`.

`CARGA_DIARIA_INICIO` (AAAA-MM-DD) é a partir de quando a carga diária é cobrada; vazia, não é.
Saída: 2 se faltar configuração.
"""

from __future__ import annotations

import os
import sys
import threading
from datetime import date

from observability.monitor.coletas import montar
from observability.monitor.metricas import Fonte, Painel, log, servidor


def laco(painel: Painel, fonte: Fonte, parar: threading.Event) -> None:
    while not parar.is_set():
        painel.coletar(fonte)
        parar.wait(fonte.intervalo_s)


def ler_inicio_da_carga(valor: str) -> date | None:
    return date.fromisoformat(valor.strip()) if valor.strip() else None


def main() -> int:
    from db.conexao import PreCondicao, dsn_api, dsn_simulador

    try:
        dsns = dsn_simulador(), dsn_api()
        inicio = ler_inicio_da_carga(os.environ.get("CARGA_DIARIA_INICIO", ""))
    except PreCondicao as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    except ValueError:
        log.erro("pre_condicao", "CARGA_DIARIA_INICIO precisa ser AAAA-MM-DD")
        return 2
    fontes = montar(*dsns, os.environ.get("KAFKA_BOOTSTRAP", "127.0.0.1:19092"),
                    os.environ.get("CONTRATOS_REGISTRO", "http://127.0.0.1:18081"), inicio)
    painel = Painel(fontes)
    porta = int(os.environ.get("SAUDE_PORTA", "9407"))
    parar = threading.Event()
    for fonte in fontes:
        threading.Thread(target=laco, args=(painel, fonte, parar), name=fonte.nome,
                         daemon=True).start()
    log.info("monitor_iniciado", porta=porta, fontes=[f.nome for f in fontes])
    http = servidor(painel, porta)
    try:
        http.serve_forever()
    except KeyboardInterrupt:
        return 0
    finally:
        parar.set()
        http.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
