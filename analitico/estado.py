"""Estado atual de cada tabela do histórico, atualizado a cada carga pelas linhas novas.

Regra do merge, pela chave primária: fica a versão de maior `(commit_em, lsn)`; uma versão mais
antiga que chega depois é ignorada; `op = 'd'` apaga. O retrato repetido de cada sessão traz as
mesmas chaves com `commit_em` maior e conta uma vez. CPF, nome e identificadores de aparelho nunca
entram no estado.

Duas implementações da mesma interface: Delta no Unity Catalog (produção, `MERGE`) e memória
(testes locais, onde não há Delta).
"""

from __future__ import annotations

from typing import Any, Protocol

from analitico.tabelas import METADADOS, PROIBIDAS, TABELAS, Tabela

CATALOGO = "workspace.creditpulse"

__all__ = ["CATALOGO", "PROIBIDAS", "Estado", "EstadoDelta", "EstadoMemoria", "sql_merge"]


class Estado(Protocol):
    def ler(self, tabela: str) -> Any: ...

    def aplicar(self, tabela: str, novas: Any) -> dict[str, int]:
        """Aplica as linhas lidas do arquivo (com `op`); devolve inseridas, atualizadas e
        apagadas."""

    def recriar(self) -> None:
        """Esvazia todas as tabelas (sessão nova)."""


def _colunas(tabela: Tabela) -> list[str]:
    return [*tabela.nomes, *(nome for nome, _ in METADADOS)]


def ultimas_versoes(novas: Any, tabela: Tabela) -> Any:
    """A versão mais nova de cada chave entre as linhas lidas (colunas do estado e `op`)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    janela = Window.partitionBy(tabela.chave).orderBy(F.col("commit_em").desc(),
                                                      F.col("lsn").desc())
    return (novas.select(*_colunas(tabela), "op")
            .withColumn("_ordem", F.row_number().over(janela))
            .where(F.col("_ordem") == 1).drop("_ordem"))


class EstadoMemoria:
    def __init__(self, spark: Any) -> None:
        self._spark = spark
        self._tabelas: dict[str, Any] = {}
        self.recriar()

    def recriar(self) -> None:
        self._tabelas = {nome: self._spark.createDataFrame([], t.ddl())
                         for nome, t in TABELAS.items()}

    def ler(self, tabela: str) -> Any:
        return self._tabelas[tabela]

    def aplicar(self, tabela: str, novas: Any) -> dict[str, int]:
        from pyspark.sql import functions as F

        t = TABELAS[tabela]
        atual = self._tabelas[tabela]
        n = ultimas_versoes(novas, t)
        juntas = n.join(atual.select(t.chave, F.col("commit_em").alias("_c"),
                                     F.col("lsn").alias("_l")), t.chave, "left")
        mais_nova = (F.col("_c").isNull() | (F.col("commit_em") > F.col("_c"))
                     | ((F.col("commit_em") == F.col("_c")) & (F.col("lsn") > F.col("_l"))))
        efetivas = juntas.where(mais_nova).cache()
        existia, apaga = F.col("_c").isNotNull(), F.col("op") == "d"
        linha = efetivas.agg(
            F.sum((~existia & ~apaga).cast("int")).alias("inseridas"),
            F.sum((existia & ~apaga).cast("int")).alias("atualizadas"),
            F.sum((existia & apaga).cast("int")).alias("apagadas"),
        ).first()
        novo = (atual.join(efetivas.select(t.chave), t.chave, "left_anti")
                .unionByName(efetivas.where(~apaga).select(*_colunas(t))))
        self._tabelas[tabela] = self._spark.createDataFrame(novo.toPandas(), t.ddl())
        efetivas.unpersist()
        return {chave: int(linha[chave] or 0) for chave in ("inseridas", "atualizadas",
                                                             "apagadas")}


def sql_merge(destino: str, origem: str, tabela: Tabela) -> str:
    colunas = _colunas(tabela)
    mais_nova = "(s.commit_em > t.commit_em OR (s.commit_em = t.commit_em AND s.lsn > t.lsn))"
    return (
        f"MERGE INTO {destino} t USING {origem} s ON t.{tabela.chave} = s.{tabela.chave} "
        f"WHEN MATCHED AND {mais_nova} AND s.op = 'd' THEN DELETE "
        f"WHEN MATCHED AND {mais_nova} THEN UPDATE SET "
        + ", ".join(f"t.{c} = s.{c}" for c in colunas)
        + " WHEN NOT MATCHED AND s.op <> 'd' THEN INSERT ("
        + ", ".join(colunas) + ") VALUES (" + ", ".join(f"s.{c}" for c in colunas) + ")"
    )


class EstadoDelta:
    """Tabelas Delta gerenciadas `workspace.creditpulse.estado_<tabela>`."""

    def __init__(self, spark: Any, catalogo: str = CATALOGO) -> None:
        self._spark = spark
        self._catalogo = catalogo
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalogo}")
        for nome, tabela in TABELAS.items():
            spark.sql(f"CREATE TABLE IF NOT EXISTS {self._nome(nome)} ({tabela.ddl()}) "
                      "USING DELTA")

    def _nome(self, tabela: str) -> str:
        return f"{self._catalogo}.estado_{tabela}"

    def recriar(self) -> None:
        for nome, tabela in TABELAS.items():
            self._spark.sql(f"CREATE OR REPLACE TABLE {self._nome(nome)} ({tabela.ddl()}) "
                            "USING DELTA")

    def ler(self, tabela: str) -> Any:
        return self._spark.table(self._nome(tabela))

    def aplicar(self, tabela: str, novas: Any) -> dict[str, int]:
        t = TABELAS[tabela]
        visao = f"_novas_{tabela}"
        ultimas_versoes(novas, t).createOrReplaceTempView(visao)
        resultado = self._spark.sql(sql_merge(self._nome(tabela), visao, t)).first()
        return {
            "inseridas": int(resultado["num_inserted_rows"]),
            "atualizadas": int(resultado["num_updated_rows"]),
            "apagadas": int(resultado["num_deleted_rows"]),
        }
