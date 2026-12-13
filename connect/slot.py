"""Slot de replicação `creditpulse_slot`: medir e remover (data-model.md, seção 1.4; research C3).

Tudo com o papel `debezium`: no Azure, o administrador não tem `REPLICATION` e não remove o slot
(fase 0, ADR 009).
"""

from __future__ import annotations

import time
from dataclasses import asdict, dataclass

import psycopg

SLOT = "creditpulse_slot"
MIB = 1024**2
LIMITE_AVISO = 768 * MIB
LIMITE_ERRO = 1024 * MIB

_CONSULTA = """
SELECT active,
       COALESCE(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn), 0)::bigint,
       confirmed_flush_lsn::text
  FROM pg_replication_slots
 WHERE slot_name = %s
"""


@dataclass(frozen=True)
class EstadoSlot:
    existe: bool
    ativo: bool = False
    retido_bytes: int = 0
    confirmed_flush_lsn: str | None = None

    def como_dict(self) -> dict[str, object]:
        return asdict(self)


def medir(dsn: str, slot: str = SLOT) -> EstadoSlot:
    with psycopg.connect(dsn, autocommit=True) as conn:
        linha = conn.execute(_CONSULTA, (slot,)).fetchone()
    if linha is None:
        return EstadoSlot(existe=False)
    ativo, retido, lsn = linha
    return EstadoSlot(existe=True, ativo=bool(ativo), retido_bytes=int(retido),
                      confirmed_flush_lsn=lsn)


class SlotAtivo(RuntimeError):
    """O slot está em uso por uma conexão de replicação: não pode ser removido."""


def remover(dsn: str, slot: str = SLOT, timeout_s: float = 60, intervalo_s: float = 2) -> int:
    """Remove o slot inativo; espera até `timeout_s` a conexão de replicação fechar.

    Devolve o número de tentativas (0 se o slot já não existia). Lança `SlotAtivo` se ele
    continuar ativo depois do prazo.
    """
    limite = time.monotonic() + timeout_s
    tentativas = 0
    while True:
        estado = medir(dsn, slot)
        if not estado.existe:
            return tentativas
        tentativas += 1
        if not estado.ativo:
            with psycopg.connect(dsn, autocommit=True) as conn:
                conn.execute(
                    "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
                    "WHERE slot_name = %s AND NOT active",
                    (slot,),
                )
            continue
        if time.monotonic() >= limite:
            raise SlotAtivo(f"slot {slot} continua ativo após {timeout_s:.0f} s")
        time.sleep(intervalo_s)


def classificar(retido_bytes: int) -> str:
    """`ok`, `aviso` (≥ 768 MiB) ou `erro` (> 1 GiB) (research C7)."""
    if retido_bytes > LIMITE_ERRO:
        return "erro"
    if retido_bytes >= LIMITE_AVISO:
        return "aviso"
    return "ok"
