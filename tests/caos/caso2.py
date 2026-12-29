"""Caso 2: o TaskManager é morto com uma janela de rajada aberta.

Com a fonte parada, o tempo dos eventos não anda e a janela fica aberta: ao vivo ela dura poucos
segundos, menos que o intervalo entre checkpoints. A referência sem falha é o replay dos mesmos
eventos.
"""

from __future__ import annotations

from typing import Any

from flink import comparar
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
JOB = "velocity"


def _esperar_rajada_no_checkpoint(amb: Ambiente) -> int:
    """O id de um checkpoint do `velocity` que já inclui a rajada.

    O atraso por grupo só zera quando um checkpoint confirma a leitura. Por isso a ordem importa:
    primeiro a captura, depois o `validador`, depois o `velocity`.
    """
    lsn = amb.lsn()
    esperar(amb, lambda: amb.captura_chegou(lsn), 120, "captura da rajada")
    for job in ("validador", JOB):
        esperar(amb, lambda j=job: amb.lag((j,))[f"flink-{j}"] == 0, 180, f"leitura no {job}")
    ultimo = amb.ultimo_checkpoint(JOB)
    if not ultimo:
        raise Reprovado("nenhum checkpoint concluído no velocity")
    return ultimo["id"]


def roteiro(amb: Ambiente, r: dict[str, Any]) -> None:
    jids, antes = amb.jids(), amb.reinicios()
    amb.ligar_fonte()
    amb.dormir(AQUECER_S)
    r["ponto_de_replay"] = amb.guardar_ponto()
    amb.dormir(AQUECER_S / 2)
    amb.parar_fonte()

    aparelho = amb.rajada()
    checkpoint = _esperar_rajada_no_checkpoint(amb)
    if amb.envio_do_alerta(aparelho) is not None:
        raise Reprovado("a janela fechou antes da falha")
    r["falha_em"] = amb.agora().isoformat()
    log.info("falha_provocada", caso=2, checkpoint=checkpoint)
    amb.derrubar_taskmanager()
    r["fim_falha_em"] = amb.agora().isoformat()
    # O jobmanager leva alguns segundos para notar: até lá, os jobs ainda aparecem em execução.
    esperar(amb, lambda: amb.reinicios()[f"job:{JOB}"] > antes[f"job:{JOB}"]
            if JOB in amb.jids() else False, 600, "retomada do velocity")

    recuperar(amb, r)
    registrar_reinicios(amb, r, jids, antes)
    r["checkpoint_retomado"] = {**(amb.checkpoint_restaurado(JOB) or {}),
                                "primeiro_com_a_rajada": checkpoint}
    amb.ligar_fonte()
    esperar(amb, lambda: amb.envio_do_alerta(aparelho) is not None, 600, "alerta da janela aberta")
    amb.parar_fonte()
    conferir_resultado(amb, r)

    com_falha = amb.retrato()
    r["replay_partiu_de"] = amb.refazer_por_replay()
    r["comparacao"] = comparar.comparar(com_falha, amb.retrato())
    conferir_resultado(amb, r)  # de novo: o replay também não pode repetir mensagem
