"""`GET /v1/carteira?modalidade=&uf=`: totais recalculados dos saldos e os segmentos."""

from __future__ import annotations

from decimal import ROUND_HALF_EVEN, Decimal
from enum import StrEnum
from typing import Annotated, Any

from fastapi import APIRouter, Depends, Query

from api.banco import Banco
from api.modelos import Carteira
from api.rotas.comum import ERROS, QUATRO_CASAS, banco, texto

rotas = APIRouter()

SALDOS = ("saldo_total", "saldo_em_dia", "saldo_1_30", "saldo_31_60", "saldo_61_90",
          "saldo_mais_90", "provisao_total")


class Modalidade(StrEnum):
    pessoal = "pessoal"
    consignado = "consignado"
    cartao = "cartao"


def razao(parte: Decimal, total: Decimal) -> str:
    if not total:
        return "0.0000"
    return str((parte / total).quantize(QUATRO_CASAS, rounding=ROUND_HALF_EVEN))


def totais(segmentos: list[dict[str, Any]]) -> dict[str, Any]:
    soma = {c: sum((Decimal(s[c]) for s in segmentos), Decimal("0.00")) for c in SALDOS}
    over30 = soma["saldo_31_60"] + soma["saldo_61_90"] + soma["saldo_mais_90"]
    return {
        "qtd_contratos": sum(s["qtd_contratos"] for s in segmentos),
        **{c: texto(v) for c, v in soma.items()},
        "over30_pct": razao(over30, soma["saldo_total"]),
        "over90_pct": razao(soma["saldo_mais_90"], soma["saldo_total"]),
    }


@rotas.get("/carteira", response_model=Carteira, responses=ERROS,
           summary="Carteira agregada por modalidade e UF")
async def carteira(
    db: Annotated[Banco, Depends(banco)],
    modalidade: Annotated[Modalidade | None, Query()] = None,
    uf: Annotated[str | None, Query(pattern=r"^[A-Z]{2}$")] = None,
) -> dict:
    linhas = await db.todos(
        "SELECT modalidade, uf, qtd_contratos, saldo_total, saldo_em_dia, saldo_1_30, "
        "saldo_31_60, saldo_61_90, saldo_mais_90, over30_pct, over90_pct, provisao_total, "
        "atualizado_em FROM serving.posicao_carteira "
        "WHERE (%(m)s::TEXT IS NULL OR modalidade = %(m)s) AND (%(u)s::TEXT IS NULL OR uf = %(u)s) "
        "ORDER BY modalidade, uf",
        {"m": modalidade.value if modalidade else None, "u": uf})
    segmentos = [{**s, **{c: texto(s[c]) for c in (*SALDOS, "over30_pct", "over90_pct")}}
                 for s in linhas]
    return {"filtro": {"modalidade": modalidade.value if modalidade else None, "uf": uf},
            "totais": totais(linhas), "segmentos": segmentos}
