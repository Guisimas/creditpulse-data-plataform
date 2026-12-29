"""Reinicia o Postgres do ambiente pelo serviço da nuvem: a falha do teste de caos 3.

Uso: python -m infra.reiniciar_postgres (na máquina do operador, com `az login`)
Códigos: 0 sucesso, 1 falha, 2 pré-condição.
"""

from __future__ import annotations

import json
import sys

from infra.metricas_postgres import recurso_postgres
from infra.operar import Falha, PreCondicao, _momento, az, ler_env, log


def main() -> int:
    try:
        assinatura = ler_env().get("SUBSCRIPTION_ID")
        if not assinatura:
            raise PreCondicao("preencha SUBSCRIPTION_ID no .env")
        recurso = recurso_postgres(assinatura)
    except (PreCondicao, Falha, OSError) as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    pedido = _momento()
    try:
        az("postgres", "flexible-server", "restart", "--ids", recurso)
    except Falha as erro:
        log.erro("reinicio_falhou", str(erro))
        return 1
    print(json.dumps({"servidor": recurso.rsplit("/", 1)[-1], "pedido_em": pedido,
                      "concluido_em": _momento()}, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
