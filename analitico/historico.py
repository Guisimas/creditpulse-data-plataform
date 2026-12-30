"""Partições novas do histórico no data lake (`historico/cdc/<tabela>/data=AAAA-MM-DD/`).

O job `arquivamento` grava uma partição por tabela e dia simulado, com `_SUCCESS` quando ela é
confirmada; arquivos que começam com `.` ainda estão sendo gravados. Um dia D é processável quando o
calendário tem a partição dele confirmada (o fechamento do dia está nela) e nenhuma tabela tem uma
partição D sem `_SUCCESS`. A leitura para no primeiro dia que não é processável, em todas as
tabelas: nada de dia novo depois de um buraco.

O serverless do Databricks não lê o data lake por `abfss://` (ADR 009): os arquivos são listados e
lidos pelo SDK do Azure, no driver, e viram DataFrames pelo Arrow.
"""

from __future__ import annotations

import io
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import date
from typing import Any, Protocol

from analitico.tabelas import TABELAS

PREFIXO = "historico/cdc"
CONTAINER = "bronze"
CALENDARIO = "calendario_operacional"
LINHAS_POR_LOTE = 200_000
_PARTICAO = re.compile(r"/data=(\d{4}-\d{2}-\d{2})/")


class ClienteLago(Protocol):
    def listar(self, prefixo: str) -> list[str]:
        """Caminhos de todos os arquivos sob o prefixo, recursivamente."""

    def ler(self, caminho: str) -> bytes: ...


@dataclass
class Plano:
    dias: list[date] = field(default_factory=list)
    arquivos: dict[str, list[str]] = field(default_factory=lambda: {t: [] for t in TABELAS})
    parado_em: date | None = None

    @property
    def ultimo_dia(self) -> date | None:
        return self.dias[-1] if self.dias else None


def dia_da_particao(caminho: str) -> date | None:
    achado = _PARTICAO.search(caminho)
    if not achado:
        return None
    try:
        return date.fromisoformat(achado.group(1))
    except ValueError:
        return None


@dataclass
class _Particao:
    confirmada: bool = False
    arquivos: list[str] = field(default_factory=list)


def _particoes(cliente: ClienteLago, tabela: str) -> dict[date, _Particao]:
    saida: dict[date, _Particao] = {}
    for caminho in cliente.listar(f"{PREFIXO}/{tabela}"):
        dia = dia_da_particao(caminho)
        if dia is None:
            continue
        particao = saida.setdefault(dia, _Particao())
        nome = caminho.rsplit("/", 1)[-1]
        if nome == "_SUCCESS":
            particao.confirmada = True
        elif not nome.startswith((".", "_")):
            particao.arquivos.append(caminho)
    return saida


def planejar(cliente: ClienteLago, depois_de: date | None) -> Plano:
    """As partições a ler: os dias processáveis depois de `depois_de`, em sequência."""
    por_tabela = {tabela: _particoes(cliente, tabela) for tabela in TABELAS}
    candidatos = sorted({dia for particoes in por_tabela.values() for dia in particoes
                         if depois_de is None or dia > depois_de})
    plano = Plano()
    for dia in candidatos:
        fechado = por_tabela[CALENDARIO].get(dia)
        pendente = any(not p[dia].confirmada for p in por_tabela.values() if dia in p)
        if fechado is None or not fechado.confirmada or pendente:
            plano.parado_em = dia
            break
        plano.dias.append(dia)
        for tabela, particoes in por_tabela.items():
            if dia in particoes:
                plano.arquivos[tabela].extend(sorted(particoes[dia].arquivos))
    return plano


def _colunas(tabela: str) -> list[str]:
    return [*TABELAS[tabela].nomes, "commit_em", "lsn", "dia_simulado", "op"]


def ler_arrow(cliente: ClienteLago, arquivos: list[str], tabela: str) -> Any:
    """Os arquivos de uma tabela numa só tabela do Arrow, só com as colunas do estado e `op`."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    colunas = _colunas(tabela)
    partes = [pq.read_table(io.BytesIO(cliente.ler(c)), columns=colunas) for c in arquivos]
    if not partes:
        return None
    # "permissive" alarga decimais e inteiros entre arquivos (o tipo final vem do estado).
    return pa.concat_tables(partes, promote_options="permissive")


def para_spark(spark: Any, tabela_arrow: Any, tabela: str) -> Any:
    """Arrow → DataFrame com os tipos do estado, em lotes (o retrato inicial tem ~1 milhão de
    linhas e vai do driver para o cluster)."""
    from functools import reduce

    from pyspark.sql import functions as F

    ddl = TABELAS[tabela].ddl(com_op=True)
    if tabela_arrow is None or tabela_arrow.num_rows == 0:
        return spark.createDataFrame([], ddl)
    tipos = dict(spark.createDataFrame([], ddl).dtypes)
    lotes = []
    for inicio in range(0, tabela_arrow.num_rows, LINHAS_POR_LOTE):
        parte = spark.createDataFrame(tabela_arrow.slice(inicio, LINHAS_POR_LOTE))
        lotes.append(parte.select([F.col(c).cast(tipos[c]).alias(c) for c in tipos]))
    return reduce(lambda a, b: a.unionByName(b), lotes)


def ler(spark: Any, cliente: ClienteLago, plano: Plano) -> dict[str, Any]:
    """`tabela → DataFrame` com as linhas das partições do plano (com `op`)."""
    return {tabela: para_spark(spark, ler_arrow(cliente, plano.arquivos[tabela], tabela), tabela)
            for tabela in TABELAS}


class ClienteAdls:
    """O data lake de verdade, com o service principal de leitura do analítico."""

    def __init__(self, conta: str, tenant: str, cliente_id: str, segredo: str) -> None:
        from azure.identity import ClientSecretCredential
        from azure.storage.filedatalake import DataLakeServiceClient

        credencial = ClientSecretCredential(tenant, cliente_id, segredo)
        servico = DataLakeServiceClient(f"https://{conta}.dfs.core.windows.net",
                                        credential=credencial)
        self._sistema = servico.get_file_system_client(CONTAINER)

    def listar(self, prefixo: str) -> list[str]:
        try:
            return [c.name for c in self._sistema.get_paths(path=prefixo, recursive=True)
                    if not c.is_directory]
        except Exception as erro:  # pasta ainda inexistente: nenhum arquivo
            if type(erro).__name__ != "ResourceNotFoundError":
                raise
            return []

    def ler(self, caminho: str) -> bytes:
        return self._sistema.get_file_client(caminho).download_file().readall()


def contar(tabelas: Mapping[str, Any]) -> dict[str, int]:
    return {nome: df.count() for nome, df in tabelas.items()}
