"""Curva de safra (`serving.safra_mensal`).

A safra é o mês da contratação. O MOB m termina no fim do m-ésimo mês depois da safra (o MOB 0 é o
fim do próprio mês), e só entram MOBs que já terminaram na data de referência. O `overX_pct` é a
participação do valor contratado dos contratos que passaram, alguma vez até o fim do MOB, de X dias
de atraso: a curva é acumulada e nunca diminui, mesmo quando o contrato volta a ficar em dia. Uma
safra com menos de `min_contratos` contratos na modalidade não gera linha.
"""

from __future__ import annotations

from datetime import date
from typing import Any

from analitico.calendario import fim_do_mes, fins_de_mes, para_dataframe, primeiro_dia_acima
from analitico.tabelas import MODALIDADES

COLUNAS = ("safra", "modalidade", "mob", "qtd_contratos", "saldo_inicial", "over30_pct",
           "over60_pct", "over90_pct")
LIMITES = (30, 60, 90)


def coluna_modalidade(produto: Any) -> Any:
    from pyspark.sql import functions as F

    expressao = None
    for produto_id, modalidade in MODALIDADES.items():
        expressao = (F.when(produto == produto_id, F.lit(modalidade)) if expressao is None
                     else expressao.when(produto == produto_id, F.lit(modalidade)))
    return expressao


def _pct(parte: Any, total: Any) -> Any:
    from pyspark.sql import functions as F

    return F.round(parte * F.lit(100) / total, 4).cast("decimal(7,4)")


def mobs(spark: Any, safras: list[str], data_referencia: date) -> Any:
    """`(safra, mob, fim)` de cada safra, com fim de mês até a data de referência."""
    linhas = []
    for s in safras:
        inicio = date(int(s[:4]), int(s[5:]), 1)
        for mob, fim in enumerate(fins_de_mes(fim_do_mes(inicio), data_referencia)):
            linhas.append((s, mob, fim))
    return para_dataframe(spark, linhas, ("safra", "mob", "fim"), "safra STRING, mob INT, fim DATE")


def calcular(contratos: Any, parcelas: Any, data_referencia: date, min_contratos: int) -> Any:
    from pyspark.sql import functions as F

    base = (contratos.where(F.col("data_contratacao") <= F.lit(data_referencia))
            .select("contrato_id", "valor_principal",
                    F.date_format("data_contratacao", "yyyy-MM").alias("safra"),
                    coluna_modalidade(F.col("produto_id")).alias("modalidade")))
    for limite in LIMITES:
        primeiro = primeiro_dia_acima(parcelas, limite).withColumnRenamed("dia", f"acima_{limite}")
        base = base.join(primeiro, "contrato_id", "left")
    tamanhos = (base.groupBy("safra", "modalidade")
                .agg(F.count("*").alias("qtd_contratos"),
                     F.sum("valor_principal").alias("saldo_inicial"))
                .where(F.col("qtd_contratos") >= min_contratos))
    safras = sorted({r.safra for r in tamanhos.select("safra").distinct().collect()})
    if not safras:
        return contratos.sparkSession.createDataFrame(
            [], "safra STRING, modalidade STRING, mob SMALLINT, qtd_contratos INT, "
                "saldo_inicial DECIMAL(14,2), over30_pct DECIMAL(7,4), over60_pct DECIMAL(7,4), "
                "over90_pct DECIMAL(7,4)")
    acima = [F.sum(F.when(F.col(f"acima_{x}") <= F.col("fim"), F.col("valor_principal"))
                   .otherwise(F.lit(0))).alias(f"valor_{x}") for x in LIMITES]
    curva = (base.join(tamanhos.select("safra", "modalidade"), ["safra", "modalidade"])
             .join(mobs(contratos.sparkSession, safras, data_referencia), "safra")
             .groupBy("safra", "modalidade", "mob").agg(*acima)
             .join(tamanhos, ["safra", "modalidade"]))
    return curva.select(
        "safra", "modalidade", F.col("mob").cast("smallint").alias("mob"),
        F.col("qtd_contratos").cast("int").alias("qtd_contratos"),
        F.col("saldo_inicial").cast("decimal(14,2)").alias("saldo_inicial"),
        *(_pct(F.col(f"valor_{x}"), F.col("saldo_inicial")).alias(f"over{x}_pct")
          for x in LIMITES),
    )


def somar_modalidades(curva: Any) -> Any:
    """A curva de cada safra com as modalidades somadas pelo valor contratado (página Safras)."""
    from pyspark.sql import functions as F

    pesos = [F.sum(F.col(f"over{x}_pct") * F.col("saldo_inicial")).alias(f"p{x}")
             for x in LIMITES]
    return (curva.groupBy("safra", "mob")
            .agg(F.sum("saldo_inicial").alias("saldo_inicial"), *pesos)
            .select("safra", "mob", "saldo_inicial",
                    *(F.round(F.col(f"p{x}") / F.col("saldo_inicial"), 4).alias(f"over{x}_pct")
                      for x in LIMITES)))
