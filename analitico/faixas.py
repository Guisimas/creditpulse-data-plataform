"""Faixas de atraso, iguais às do processamento em streaming (`Faixas.faixaDe` no Flink).

`em_dia` (0 dias), `1_30`, `31_60`, `61_90` e `mais_90` (acima de 90).
"""

from __future__ import annotations

from typing import Any

EM_DIA = "em_dia"
F1_30 = "1_30"
F31_60 = "31_60"
F61_90 = "61_90"
MAIS_90 = "mais_90"
FAIXAS = (EM_DIA, F1_30, F31_60, F61_90, MAIS_90)

LIQUIDADO = "liquidado"
BAIXADO = "baixado_prejuizo"
DESTINOS = (*FAIXAS, LIQUIDADO, BAIXADO)

# Limite superior (inclusive) de dias de cada faixa; a última não tem limite.
LIMITES = ((0, EM_DIA), (30, F1_30), (60, F31_60), (90, F61_90))


def faixa_de(dias: int) -> str:
    for limite, faixa in LIMITES:
        if dias <= limite:
            return faixa
    return MAIS_90


def coluna_faixa(dias: Any) -> Any:
    """A mesma regra como expressão do Spark sobre uma coluna de dias de atraso."""
    from pyspark.sql import functions as F

    if isinstance(dias, str):
        dias = F.col(dias)
    expressao = F.when(dias <= LIMITES[0][0], F.lit(LIMITES[0][1]))
    for limite, faixa in LIMITES[1:]:
        expressao = expressao.when(dias <= limite, F.lit(faixa))
    return expressao.otherwise(F.lit(MAIS_90))
