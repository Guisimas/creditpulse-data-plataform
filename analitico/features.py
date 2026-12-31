"""Features e retratos do modelo de PD.

Um retrato é um contrato numa data de observação T (fim de mês). Entram os contratos na carteira em
T que ainda não estão em `mais_90`; as datas de observação são os fins de mês com 12 meses simulados
completos depois deles. O rótulo é 1 se o contrato passou de 90 dias de atraso em (T, T + 12 meses].

As features usam só o que se sabia em T, com as definições do caminho quente:
- do cliente: atraso máximo entre os contratos dele na carteira, propostas criadas no dia T (as 24 h
  antes do fim de T), comprometimento da renda (parcelas que vencem no mês seguinte a T sobre a
  renda) e saldo total em T (parcelas ainda não pagas);
- do contrato: modalidade, prazo, taxa, MOB e dias de atraso em T;
- do cadastro: score, renda e região (pela UF).
"""

from __future__ import annotations

from datetime import date
from typing import Any

from analitico.calendario import carteira_em, fim_do_mes, fins_de_mes, para_dataframe, somar_meses
from analitico.faixas import FAIXAS
from analitico.safra import coluna_modalidade
from analitico.tabelas import REGIAO_DA_UF

NUMERICAS = ("prazo_meses", "taxa_juros_mensal", "mob", "dias_atraso", "dias_atraso_max",
             "qtd_propostas_24h", "comprometimento_renda", "saldo_total", "score_bureau",
             "renda_mensal")
CATEGORICAS = ("modalidade", "regiao")
MAIS_90 = FAIXAS[-1]
LIMITE_EVENTO = 90


def horizonte(data_observacao: date, meses: int) -> date:
    return fim_do_mes(somar_meses(data_observacao, meses))


def datas_observacao(inicio: date, data_referencia: date, meses: int) -> list[date]:
    """Fins de mês desde o mês de `inicio` com o horizonte inteiro até a data de referência."""
    return [t for t in fins_de_mes(fim_do_mes(inicio), data_referencia)
            if horizonte(t, meses) <= data_referencia]


def coluna_regiao(uf: Any) -> Any:
    from pyspark.sql import functions as F

    expressao = None
    for sigla, regiao in sorted(REGIAO_DA_UF.items()):
        expressao = (F.when(uf == sigla, F.lit(regiao)) if expressao is None
                     else expressao.when(uf == sigla, F.lit(regiao)))
    return expressao


def calcular(estado: dict[str, Any], dias: list[date], dias_baixa: int) -> Any:
    """Uma linha por contrato na carteira em cada dia, com `data` e as features."""
    from pyspark.sql import functions as F

    spark = estado["contrato"].sparkSession
    contratos, parcelas = estado["contrato"], estado["parcela"]
    carteira = carteira_em(contratos, parcelas,
                           para_dataframe(spark, [(d,) for d in sorted(set(dias))], ("data",),
                                          "data DATE"), dias_baixa)
    base = carteira.join(
        contratos.select("contrato_id", "cliente_id", "produto_id", "prazo_meses",
                         "taxa_juros_mensal", "data_contratacao"), "contrato_id")
    por_cliente = base.groupBy("cliente_id", "data").agg(
        F.max("dias_atraso").alias("dias_atraso_max"), F.sum("saldo").alias("saldo_total"))
    # Parcelas dos contratos do cliente na carteira que vencem no mês seguinte a T.
    vencendo = (
        base.select("contrato_id", "cliente_id", "data")
        .join(parcelas.select("contrato_id", "data_vencimento", "valor_parcela"), "contrato_id")
        .where((F.col("data_vencimento") > F.col("data"))
               & (F.col("data_vencimento") <= F.last_day(F.add_months("data", 1))))
        .groupBy("cliente_id", "data").agg(F.sum("valor_parcela").alias("a_vencer"))
    )
    propostas = (
        estado["proposta"].select("cliente_id", "criado_em")
        .join(base.select("cliente_id", "data").distinct(), "cliente_id")
        .where((F.col("criado_em") >= F.col("data").cast("timestamp"))
               & (F.col("criado_em") < F.date_add("data", 1).cast("timestamp")))
        .groupBy("cliente_id", "data").agg(F.count("*").alias("qtd_propostas_24h"))
    )
    clientes = estado["cliente"].select("cliente_id", "uf", "renda_mensal", "score_bureau")
    renda = F.col("renda_mensal").cast("double")
    mob = ((F.year("data") * 12 + F.month("data"))
           - (F.year("data_contratacao") * 12 + F.month("data_contratacao")))
    return (
        base.join(por_cliente, ["cliente_id", "data"])
        .join(vencendo, ["cliente_id", "data"], "left")
        .join(propostas, ["cliente_id", "data"], "left")
        .join(clientes, "cliente_id")
        .select(
            "contrato_id", "cliente_id", "data", "faixa",
            coluna_modalidade(F.col("produto_id")).alias("modalidade"),
            coluna_regiao(F.col("uf")).alias("regiao"),
            F.col("prazo_meses").cast("double").alias("prazo_meses"),
            F.col("taxa_juros_mensal").cast("double").alias("taxa_juros_mensal"),
            mob.cast("double").alias("mob"),
            F.col("dias_atraso").cast("double").alias("dias_atraso"),
            F.col("dias_atraso_max").cast("double").alias("dias_atraso_max"),
            F.coalesce("qtd_propostas_24h", F.lit(0)).cast("double").alias("qtd_propostas_24h"),
            F.when(renda > 0, F.coalesce(F.col("a_vencer").cast("double"), F.lit(0.0)) / renda)
            .otherwise(F.lit(None).cast("double")).alias("comprometimento_renda"),
            F.col("saldo_total").cast("double").alias("saldo_total"),
            F.col("score_bureau").cast("double").alias("score_bureau"),
            renda.alias("renda_mensal"),
        )
    )


def retratos(estado: dict[str, Any], datas: list[date], data_referencia: date,
             horizonte_meses: int, dias_baixa: int) -> Any:
    """Os retratos de treino nas datas dadas, com `data_observacao` e `rotulo`."""
    from pyspark.sql import functions as F

    spark = estado["contrato"].sparkSession
    validas = [t for t in datas if horizonte(t, horizonte_meses) <= data_referencia]
    if not validas:
        raise ValueError("nenhuma data de observação com o horizonte completo")
    janelas = para_dataframe(spark, [(t, horizonte(t, horizonte_meses)) for t in validas],
                             ("data", "fim_horizonte"), "data DATE, fim_horizonte DATE")
    linhas = calcular(estado, validas, dias_baixa).where(F.col("faixa") != MAIS_90)
    limite = F.date_add(F.col("data_vencimento"), LIMITE_EVENTO + 1)
    eventos = (
        linhas.select("contrato_id", "data").join(janelas, "data")
        .join(estado["parcela"].select("contrato_id", "data_vencimento", "data_pagamento"),
              "contrato_id")
        .where((limite > F.col("data")) & (limite <= F.col("fim_horizonte"))
               & (F.col("data_pagamento").isNull() | (F.col("data_pagamento") > limite)))
        .select("contrato_id", "data").distinct().withColumn("rotulo", F.lit(1))
    )
    return (linhas.join(eventos, ["contrato_id", "data"], "left")
            .withColumn("rotulo", F.coalesce("rotulo", F.lit(0)).cast("int"))
            .withColumnRenamed("data", "data_observacao")
            .drop("faixa"))


def para_escorar(estado: dict[str, Any], data_referencia: date, dias_baixa: int) -> Any:
    """Todos os contratos na carteira na data de referência, com as features nela."""
    return (calcular(estado, [data_referencia], dias_baixa)
            .withColumnRenamed("data", "data_referencia").drop("faixa"))
