"""Caso 3: o Postgres do Azure é reiniciado pelo serviço da nuvem.

O reinício sai da máquina do operador (`make chaos-reiniciar-postgres`), porque a VM não tem login
na nuvem. Este comando observa, conta o prazo da primeira conexão aceita e mede.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from tests.caos.comum import (
    Ambiente,
    Reprovado,
    conferir_resultado,
    log,
    recuperar,
    registrar_reinicios,
)

AQUECER_S = 120
ESPERA_DO_REINICIO_S = 1800
DEPOIS_S = 60


def _esperar_reinicio(amb: Ambiente) -> tuple[datetime, datetime]:
    """Última conexão antes da queda e a primeira aceita pelo servidor novo."""
    original = amb.banco_no_ar_desde()
    inicio = ultima_boa = amb.agora()
    while (amb.agora() - inicio).total_seconds() < ESPERA_DO_REINICIO_S:
        desde = amb.banco_no_ar_desde()
        if desde == original:
            ultima_boa = amb.agora()
        elif desde is not None:
            return ultima_boa, amb.agora()
        amb.dormir(1)
    raise Reprovado("o reinício do Postgres não foi visto")


def roteiro(amb: Ambiente, r: dict[str, Any]) -> None:
    jids, antes = amb.jids(), amb.reinicios()
    amb.ligar_fonte()
    amb.dormir(AQUECER_S)
    log.info("aguardando_reinicio",
             "rode agora `make chaos-reiniciar-postgres` na máquina do operador")
    caiu, voltou = _esperar_reinicio(amb)
    r["falha_em"], r["fim_falha_em"] = caiu.isoformat(), voltou.isoformat()
    log.info("banco_voltou", caso=3)

    # Feita pelo próprio teste, para haver um alerta novo dentro do prazo: não é ação humana.
    aparelho: list[str] = []

    def alerta_enviado() -> bool:
        if not aparelho:
            aparelho.append(amb.rajada())
            r["rajada_em"] = amb.agora().isoformat()
        r["alerta_novo"] = amb.envio_do_alerta(aparelho[0])
        return r["alerta_novo"] == "enviado"

    recuperar(amb, r, consumo=True, tambem=alerta_enviado, o_que="envio de um alerta novo")
    registrar_reinicios(amb, r, jids, antes)
    amb.dormir(DEPOIS_S)
    amb.parar_fonte()
    conferir_resultado(amb, r)
