"""A carteira numa data passada: dias de atraso, faixa, saldo e saída de cada contrato.

O estado guarda só a versão atual de cada linha, então tudo aqui é reconstruído pelas datas que o
OLTP grava (vencimento e pagamento das parcelas, contratação), e não pelo status de hoje:

- uma parcela está em atraso em D se venceu antes de D e não foi paga até D (paga em D conta como
  paga); os dias de atraso do contrato são D menos o vencimento da parcela em atraso mais antiga;
- o contrato está na carteira em D se foi contratado até D e ainda não saiu: a liquidação é o dia
  da última parcela paga; a baixa é o primeiro dia em que o atraso passa de `dias_baixa` (a regra
  do fechamento do simulador), porque o retrato da captura não guarda o dia da baixa;
- o saldo em D é a soma das parcelas não pagas até D (aproximação: o OLTP não guarda o saldo de cada
  dia).
"""

from __future__ import annotations

import calendar
from collections.abc import Sequence
from datetime import date
from typing import Any

from analitico.faixas import BAIXADO, LIQUIDADO, coluna_faixa


def fim_do_mes(dia: date) -> date:
    return date(dia.year, dia.month, calendar.monthrange(dia.year, dia.month)[1])


def somar_meses(dia: date, meses: int) -> date:
    total = dia.year * 12 + dia.month - 1 + meses
    ano, mes = divmod(total, 12)
    return date(ano, mes + 1, min(dia.day, calendar.monthrange(ano, mes + 1)[1]))


def fins_de_mes(inicio: date, fim: date) -> list[date]:
    """Os fins de mês E com `inicio <= E <= fim`."""
    saida = []
    atual = fim_do_mes(inicio)
    while atual <= fim:
        if atual >= inicio:
            saida.append(atual)
        atual = fim_do_mes(somar_meses(date(atual.year, atual.month, 1), 1))
    return saida


def para_dataframe(spark: Any, linhas: list[tuple], colunas: Sequence[str], ddl: str) -> Any:
    """Linhas do driver num DataFrame, pelo pandas (Arrow), sem processo Python por tarefa."""
    import pandas as pd

    if not linhas:
        return spark.createDataFrame([], ddl)
    return spark.createDataFrame(pd.DataFrame(linhas, columns=list(colunas)), ddl)


def datas(spark: Any, dias: list[date]) -> Any:
    """DataFrame com uma coluna `data`."""
    return para_dataframe(spark, [(d,) for d in sorted(set(dias))], ("data",), "data DATE")


def _nao_paga_ate(coluna_data: Any) -> Any:
    from pyspark.sql import functions as F

    return F.col("data_pagamento").isNull() | (F.col("data_pagamento") > coluna_data)


def primeiro_dia_acima(parcelas: Any, dias: int) -> Any:
    """`(contrato_id, dia)`: o primeiro dia em que o contrato passou de `dias` dias de atraso.

    Passar de X dias em D exige uma parcela vencida em v < D - X e não paga até D; o primeiro D
    possível de cada parcela é v + X + 1. Contratos que nunca passaram não aparecem.
    """
    from pyspark.sql import functions as F

    limite = F.date_add(F.col("data_vencimento"), dias + 1)
    return (parcelas.where(_nao_paga_ate(limite))
            .groupBy("contrato_id").agg(F.min(limite).alias("dia")))


def saidas(contratos: Any, parcelas: Any, dias_baixa: int) -> Any:
    """`(contrato_id, data_saida, motivo_saida)` de cada contrato; nulos se ainda está ativo."""
    from pyspark.sql import functions as F

    ultima_paga = parcelas.groupBy("contrato_id").agg(
        F.max("data_pagamento").alias("ultima_paga"))
    baixa = primeiro_dia_acima(parcelas, dias_baixa).withColumnRenamed("dia", "dia_baixa")
    return (
        contratos.select("contrato_id", "status", "dia_simulado")
        .join(ultima_paga, "contrato_id", "left")
        .join(baixa, "contrato_id", "left")
        .select(
            "contrato_id",
            F.when(F.col("status") == LIQUIDADO, F.col("ultima_paga"))
            .when(F.col("status") == BAIXADO, F.coalesce("dia_baixa", "dia_simulado"))
            .alias("data_saida"),
            F.when(F.col("status").isin(LIQUIDADO, BAIXADO), F.col("status"))
            .alias("motivo_saida"),
        )
    )


def carteira_em(contratos: Any, parcelas: Any, datas_df: Any, dias_baixa: int) -> Any:
    """Os contratos na carteira em cada data, com `dias_atraso`, `faixa` e `saldo`.

    Colunas: `contrato_id`, `data`, `dias_atraso`, `faixa`, `saldo`, `data_saida`, `motivo_saida`.
    """
    from pyspark.sql import functions as F

    presentes = (
        contratos.select("contrato_id", "data_contratacao")
        .join(saidas(contratos, parcelas, dias_baixa), "contrato_id")
        .crossJoin(datas_df)
        .where((F.col("data_contratacao") <= F.col("data"))
               & (F.col("data_saida").isNull() | (F.col("data") < F.col("data_saida"))))
        .drop("data_contratacao")
    )
    abertas = (
        presentes.select("contrato_id", "data")
        .join(parcelas.select("contrato_id", "data_vencimento", "data_pagamento",
                              "valor_parcela"), "contrato_id")
        .where(_nao_paga_ate(F.col("data")))
        .groupBy("contrato_id", "data")
        .agg(
            F.min(F.when(F.col("data_vencimento") < F.col("data"), F.col("data_vencimento")))
            .alias("mais_antiga"),
            F.sum("valor_parcela").alias("saldo"),
        )
    )
    dias = F.coalesce(F.datediff("data", "mais_antiga"), F.lit(0))
    return (
        presentes.join(abertas, ["contrato_id", "data"], "left")
        .withColumn("dias_atraso", dias)
        .withColumn("faixa", coluna_faixa(F.col("dias_atraso")))
        .withColumn("saldo", F.coalesce("saldo", F.lit(0)).cast("decimal(14,2)"))
        .drop("mais_antiga")
    )
