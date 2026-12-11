"""Tabela Price em `Decimal` (FR-016; research R15).

Parcelas fixas arredondadas em centavos com ROUND_HALF_EVEN; a última absorve a diferença, de
modo que a soma das amortizações é exatamente o principal.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import ROUND_HALF_EVEN, Decimal, localcontext

CENTAVO = Decimal("0.01")


@dataclass(frozen=True)
class ParcelaPlano:
    numero: int
    vencimento: date
    valor: Decimal
    amortizacao: Decimal


def somar_meses(dia: date, meses: int) -> date:
    total = dia.month - 1 + meses
    return date(dia.year + total // 12, total % 12 + 1, min(dia.day, 28))


def _centavos(valor: Decimal) -> Decimal:
    return valor.quantize(CENTAVO, rounding=ROUND_HALF_EVEN)


def parcelas(
    principal: Decimal, taxa: Decimal, prazo: int, contratacao: date
) -> list[ParcelaPlano]:
    with localcontext() as ctx:
        ctx.prec = 34
        fator = (1 + taxa) ** prazo
        prestacao = _centavos(principal * taxa * fator / (fator - 1))
        saldo = principal
        resultado = []
        for numero in range(1, prazo + 1):
            juros = _centavos(saldo * taxa)
            if numero == prazo:
                amortizacao = saldo
                valor = amortizacao + juros
            else:
                amortizacao = prestacao - juros
                valor = prestacao
            saldo -= amortizacao
            resultado.append(
                ParcelaPlano(numero, somar_meses(contratacao, numero), valor, amortizacao)
            )
    return resultado
