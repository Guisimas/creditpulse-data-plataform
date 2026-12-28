"""Caso 1: a captura fica parada por 5 minutos com a fonte gravando.

`stop` da API do Kafka Connect preserva o slot e as posições; `make cdc-down` apagaria os dois.
"""

from __future__ import annotations

from typing import Any

from tests.caos.comum import (
    Ambiente,
    Reprovado,
    conferir_resultado,
    esperar,
    log,
    recuperar,
    registrar_reinicios,
)

AQUECER_S = 120
PARADA_S = 300
DEPOIS_S = 60


def roteiro(amb: Ambiente, r: dict[str, Any]) -> None:
    jids, antes = amb.jids(), amb.reinicios()
    retrato_antes = amb.eventos_de_retrato()
    amb.ligar_fonte()
    amb.dormir(AQUECER_S)

    r["falha_em"] = amb.agora().isoformat()
    log.info("falha_provocada", caso=1)
    amb.parar_conector()
    esperar(amb, lambda: amb.conector()["conector"] == "STOPPED"
            and not amb.conector()["tarefas"], 60, "parada do conector")
    posicao, marco = amb.posicao_do_conector(), amb.marco_da_fonte()
    amb.dormir(PARADA_S)
    r["captura"] = {"parada_s": PARADA_S, "fonte_gravou": amb.marco_da_fonte() != marco,
                    "posicao": posicao,
                    "posicao_preservada": amb.posicao_do_conector() == posicao}
    if amb.conector()["conector"] != "STOPPED":
        raise Reprovado("o conector voltou antes da hora")
    amb.retomar_conector()
    r["fim_falha_em"] = amb.agora().isoformat()

    recuperar(amb, r)
    registrar_reinicios(amb, r, jids, antes)
    amb.dormir(DEPOIS_S)
    amb.parar_fonte()
    conferir_resultado(amb, r)
    r["captura"]["eventos_de_retrato_novos"] = amb.eventos_de_retrato() - retrato_antes
