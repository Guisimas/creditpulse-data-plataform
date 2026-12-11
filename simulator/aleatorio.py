"""Aleatoriedade determinística (research R14).

Cada fluxo usa o seu próprio gerador, com semente derivada de (semente, partes...). Assim, um dia
ou um contrato sempre gera o mesmo resultado, qualquer que seja o ponto de reinício.
"""

from __future__ import annotations

import hashlib
import random
import uuid

NAMESPACE = uuid.UUID("6f1d3c52-8c1e-4f4a-9b0a-0c7e2d1a5b33")


def gerador(semente: int, *partes: object) -> random.Random:
    chave = "|".join([str(semente), *(str(p) for p in partes)])
    return random.Random(int.from_bytes(hashlib.sha256(chave.encode()).digest()[:16], "big"))


def uuid_deterministico(rng: random.Random) -> uuid.UUID:
    return uuid.UUID(int=rng.getrandbits(128), version=4)


def chave_idempotencia(contrato_id: int, numero: int) -> uuid.UUID:
    """Mesma parcela → mesma chave: uma nova tentativa bate na UNIQUE do banco (FR-028)."""
    return uuid.uuid5(NAMESPACE, f"{contrato_id}:{numero}:1")
