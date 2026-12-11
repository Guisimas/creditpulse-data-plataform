"""Inadimplência e pagamentos (FR-021, FR-022, FR-028, FR-029a; research R15).

Cada contrato tem um destino sorteado pela semente e pelo `contrato_id`: com probabilidade
base(modalidade) × região × score × safra, o cliente para de pagar a partir de uma parcela entre
a 1ª e a 5ª (e o contrato chega a over90 e, depois de 180 dias, à baixa). As demais parcelas são
pagas de uma vez, com o valor integral: em dia ou, numa fração delas, com atraso de 1 a 45 dias,
com probabilidade que cai com os dias.

Destino e atraso são funções puras da semente e das chaves: o dia de pagamento de uma parcela é
o mesmo em qualquer ponto de reinício.
"""

from __future__ import annotations

import random
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal
from functools import lru_cache
from typing import Any
from uuid import UUID

from simulator.aleatorio import chave_idempotencia, gerador
from simulator.dominio import price
from simulator.dominio.clientes import REGIAO
from simulator.dominio.propostas import instante

MEIOS_LIVRES = ("boleto", "pix", "debito_conta")
PESO_MEIOS = (0.35, 0.40, 0.25)
ULTIMA_PARCELA_INADIMPLENTE = 5


@dataclass(frozen=True)
class ParcelaEmAberto:
    parcela_id: int
    contrato_id: int
    numero: int
    data_vencimento: date
    valor_parcela: Decimal
    status: str
    modalidade: str
    uf: str
    score_bureau: int
    data_contratacao: date
    prazo_meses: int
    valor_principal: Decimal
    taxa_juros_mensal: Decimal


@dataclass(frozen=True)
class PlanoPagamento:
    parcela_id: int
    contrato_id: int
    numero: int
    valor: Decimal
    meio: str
    idempotency_key: UUID
    pago_em: datetime
    status_parcela: str  # paga ou paga_atraso
    data_pagamento: date
    amortizacao: Decimal


def fator_score(cfg: Mapping[str, Any], score: int) -> float:
    for minimo, maximo, fator in cfg["atraso"]["fator_score"]:
        if minimo <= score < maximo:
            return float(fator)
    return 1.0


def safra(dia: date) -> str:
    return f"{dia.year:04d}-{dia.month:02d}"


def probabilidade_inadimplencia(
    cfg: Mapping[str, Any], modalidade: str, uf: str, score: int, data_contratacao: date
) -> float:
    a = cfg["atraso"]
    p = a["base"][modalidade] * a["fator_regiao"][REGIAO[uf]] * fator_score(cfg, score)
    if safra(data_contratacao) == a["safra_piorada"]:
        p *= a["fator_safra_piorada"]
    return min(p, 0.95)


def destino(cfg: Mapping[str, Any], p: ParcelaEmAberto) -> int | None:
    """Número da parcela a partir da qual o cliente para de pagar, ou None (adimplente)."""
    rng = gerador(cfg["semente"], "destino", p.contrato_id)
    chance = probabilidade_inadimplencia(
        cfg, p.modalidade, p.uf, p.score_bureau, p.data_contratacao
    )
    if rng.random() >= chance:
        return None
    return rng.randint(1, min(p.prazo_meses, ULTIMA_PARCELA_INADIMPLENTE))


def dias_de_atraso(cfg: Mapping[str, Any], contrato_id: int, numero: int) -> int:
    a = cfg["atraso"]
    rng = gerador(cfg["semente"], "parcela", contrato_id, numero)
    if rng.random() >= a["fracao_paga_com_atraso"]:
        return 0
    # Probabilidade que cai com os dias: exponencial com média de 8 dias, até o máximo.
    return min(a["atraso_maximo_dias"], 1 + int(rng.expovariate(1 / 8)))


def data_de_pagamento(cfg: Mapping[str, Any], p: ParcelaEmAberto) -> date | None:
    parada = destino(cfg, p)
    if parada is not None and p.numero >= parada:
        return None
    return p.data_vencimento + timedelta(days=dias_de_atraso(cfg, p.contrato_id, p.numero))


@lru_cache(maxsize=65_536)
def amortizacoes(
    principal: Decimal, taxa: Decimal, prazo: int, contratacao: date
) -> tuple[Decimal, ...]:
    return tuple(p.amortizacao for p in price.parcelas(principal, taxa, prazo, contratacao))


def meio_de_pagamento(rng: random.Random, modalidade: str) -> str:
    if modalidade == "consignado":
        return "debito_folha"
    return rng.choices(MEIOS_LIVRES, weights=PESO_MEIOS)[0]


def pagamentos_do_dia(
    cfg: Mapping[str, Any], dia: date, em_aberto: list[ParcelaEmAberto]
) -> list[PlanoPagamento]:
    """Parcelas cuja data de pagamento é `dia`, na ordem de `parcela_id`."""
    plano = []
    for p in sorted(em_aberto, key=lambda x: x.parcela_id):
        if data_de_pagamento(cfg, p) != dia:
            continue
        rng = gerador(cfg["semente"], "pagamento", p.contrato_id, p.numero)
        amortizacao = amortizacoes(
            p.valor_principal, p.taxa_juros_mensal, p.prazo_meses, p.data_contratacao
        )[p.numero - 1]
        plano.append(
            PlanoPagamento(
                parcela_id=p.parcela_id,
                contrato_id=p.contrato_id,
                numero=p.numero,
                valor=p.valor_parcela,  # sempre integral (FR-029a)
                meio=meio_de_pagamento(rng, p.modalidade),
                idempotency_key=chave_idempotencia(p.contrato_id, p.numero),
                pago_em=instante(dia, rng.uniform(6 * 3600, 23 * 3600)),
                status_parcela="paga" if dia <= p.data_vencimento else "paga_atraso",
                data_pagamento=dia,
                amortizacao=amortizacao,
            )
        )
    return plano
