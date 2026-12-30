"""Roll rate mensal (`serving.roll_rate_mensal`).

Para o mês M e a modalidade, a base são os contratos na carteira no fim do mês anterior, com a faixa
dessa data. O destino é a faixa no fim de M, ou `liquidado` ou `baixado_prejuizo` se o contrato saiu
da carteira em M: toda origem tem destino, e a soma fecha 100% por construção. O percentual é pela
quantidade, com 4 casas; o maior percentual de cada origem recebe a diferença do arredondamento,
para a soma dar exatamente 100,0000. O saldo é o do fim do mês anterior. Faixa de origem sem
contrato não gera linha.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Sequence
from datetime import date
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

from analitico.calendario import carteira_em, datas, fim_do_mes, fins_de_mes, para_dataframe
from analitico.faixas import DESTINOS
from analitico.safra import coluna_modalidade

COLUNAS = ("mes_referencia", "modalidade", "faixa_origem", "faixa_destino", "qtd_contratos",
           "saldo", "pct")
DDL = ("mes_referencia STRING, modalidade STRING, faixa_origem STRING, faixa_destino STRING, "
       "qtd_contratos INT, saldo DECIMAL(14,2), pct DECIMAL(7,4)")
_CEM = Decimal("100.0000")
_CASAS = Decimal("0.0001")


def ajustar(quantidades: Sequence[tuple[str, int]]) -> dict[str, Decimal]:
    """`destino → pct` com 4 casas e soma exata de 100; a diferença vai para o maior (no empate,
    o primeiro destino na ordem das faixas)."""
    total = sum(q for _, q in quantidades)
    pcts = {d: (Decimal(q) * 100 / total).quantize(_CASAS, ROUND_HALF_UP) for d, q in quantidades}
    ordem = {d: i for i, d in enumerate(DESTINOS)}
    maior = min(pcts, key=lambda d: (-pcts[d], ordem.get(d, len(ordem)), d))
    pcts[maior] += _CEM - sum(pcts.values())
    return pcts


def calcular(contratos: Any, parcelas: Any, data_referencia: date, dias_baixa: int) -> Any:
    from pyspark.sql import functions as F

    spark = contratos.sparkSession
    primeira = contratos.agg(F.min("data_contratacao")).first()[0]
    fins = fins_de_mes(fim_do_mes(primeira), data_referencia) if primeira else []
    if len(fins) < 2:
        return spark.createDataFrame([], DDL)
    carteira = carteira_em(contratos, parcelas, datas(spark, fins), dias_baixa)
    seguinte = {anterior: atual for anterior, atual in zip(fins, fins[1:], strict=False)}
    pares = para_dataframe(spark, list(seguinte.items()), ("data", "fim_mes"),
                           "data DATE, fim_mes DATE")
    origem = (carteira.join(pares, "data")
              .select("contrato_id", "fim_mes", F.col("faixa").alias("faixa_origem"),
                      F.col("saldo").alias("saldo_origem"), "data_saida", "motivo_saida"))
    destino = carteira.select("contrato_id", F.col("data").alias("fim_mes"),
                              F.col("faixa").alias("faixa_fim"))
    modalidade = contratos.select("contrato_id",
                                  coluna_modalidade(F.col("produto_id")).alias("modalidade"))
    contagens = (
        origem.join(destino, ["contrato_id", "fim_mes"], "left")
        .join(modalidade, "contrato_id")
        .withColumn("faixa_destino",
                    F.when(F.col("data_saida") <= F.col("fim_mes"), F.col("motivo_saida"))
                    .otherwise(F.col("faixa_fim")))
        .groupBy(F.date_format("fim_mes", "yyyy-MM").alias("mes_referencia"), "modalidade",
                 "faixa_origem", "faixa_destino")
        .agg(F.count("*").alias("qtd"), F.sum("saldo_origem").alias("saldo"))
        .collect()
    )
    grupos: dict[tuple[str, str, str], list[Any]] = defaultdict(list)
    for linha in contagens:
        grupos[(linha.mes_referencia, linha.modalidade, linha.faixa_origem)].append(linha)
    saida = []
    for (mes, mod, origem_faixa), linhas in sorted(grupos.items()):
        pcts = ajustar([(r.faixa_destino, r.qtd) for r in linhas])
        for r in sorted(linhas, key=lambda r: DESTINOS.index(r.faixa_destino)):
            saida.append((mes, mod, origem_faixa, r.faixa_destino, int(r.qtd),
                          Decimal(r.saldo or 0).quantize(Decimal("0.01")), pcts[r.faixa_destino]))
    return para_dataframe(spark, saida, COLUNAS, DDL)

