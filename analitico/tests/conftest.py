"""Sessão do Spark local e um construtor de histórico pequeno, em memória, para os testes.

O histórico tem a forma do arquivo Parquet: as colunas de negócio de cada tabela mais `op`, `lsn`,
`commit_em` e `dia_simulado`. Os clientes não têm CPF nem nome (o estado nunca os guarda).
"""

from __future__ import annotations

import itertools
import os
import sys
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest

from analitico.calendario import somar_meses
from analitico.tabelas import TABELAS


@pytest.fixture(scope="session")
def spark() -> Iterator[Any]:
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    sessao = (
        SparkSession.builder.master("local[2]")
        .appName("analitico-testes")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.default.parallelism", "1")
        # Linhas locais pelo Arrow: sem processo Python por tarefa, os testes ficam bem mais
        # rápidos (no Windows, abrir cada processo custa caro).
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    sessao.sparkContext.setLogLevel("ERROR")
    yield sessao
    sessao.stop()


def criar_df(spark: Any, linhas: list[dict[str, Any]], ddl: str) -> Any:
    """DataFrame a partir de dicionários, pelo pandas e Arrow (rápido nos testes)."""
    import pandas as pd

    colunas = [campo.strip().split(" ", 1)[0] for campo in _campos(ddl)]
    return spark.createDataFrame(pd.DataFrame(linhas, columns=colunas), ddl)


def _campos(ddl: str) -> list[str]:
    """Os campos de um schema DDL, sem quebrar nos parênteses de `DECIMAL(12,2)`."""
    campos, atual, nivel = [], "", 0
    for caractere in ddl:
        nivel += {"(": 1, ")": -1}.get(caractere, 0)
        if caractere == "," and nivel == 0:
            campos.append(atual)
            atual = ""
        else:
            atual += caractere
    return [*campos, atual]


@dataclass
class HistoricoFake:
    """Histórico mínimo e coerente: cliente, proposta, contrato, parcelas, pagamentos e calendário.

    `ate` é o último dia simulado: parcelas pagas depois dele não aparecem, e o status do contrato
    (liquidado, baixado ou ativo) é o que o simulador teria gravado até esse dia.
    """

    ate: date = date(2025, 12, 31)
    dias_baixa: int = 180
    linhas: dict[str, list[dict[str, Any]]] = field(
        default_factory=lambda: {nome: [] for nome in TABELAS})
    _ids: dict[str, Iterator[int]] = field(
        default_factory=lambda: {nome: itertools.count(1) for nome in TABELAS})
    _lsn: Iterator[int] = field(default_factory=lambda: itertools.count(1000))

    def evento(self, tabela: str, linha: dict[str, Any], op: str = "c",
               dia: date | None = None) -> dict[str, Any]:
        lsn = next(self._lsn)
        completa = {nome: linha.get(nome) for nome in TABELAS[tabela].nomes}
        completa |= {
            "op": op, "lsn": lsn, "commit_em": datetime(2026, 12, 29) + timedelta(seconds=lsn),
            "dia_simulado": dia or self.ate,
        }
        self.linhas[tabela].append(completa)
        return completa

    def cliente(self, uf: str = "SP", renda: str = "5000.00", score: int = 600) -> int:
        cliente_id = next(self._ids["cliente"])
        self.evento("cliente", {
            "cliente_id": cliente_id, "data_nascimento": date(1980, 1, 1), "uf": uf,
            "municipio": "Cidade", "renda_mensal": Decimal(renda), "score_bureau": score,
            "criado_em": datetime(2024, 12, 1), "atualizado_em": datetime(2024, 12, 1),
        }, dia=date(2025, 1, 1))
        return cliente_id

    def proposta(self, cliente_id: int, criado_em: datetime, produto_id: int = 2,
                 status: str = "aprovada") -> int:
        proposta_id = next(self._ids["proposta"])
        self.evento("proposta", {
            "proposta_id": proposta_id, "cliente_id": cliente_id, "produto_id": produto_id,
            "canal": "app", "valor_solicitado": Decimal("1000.00"), "prazo_meses": 12,
            "status": status, "criado_em": criado_em, "decidido_em": criado_em,
        }, dia=criado_em.date())
        return proposta_id

    def contrato(self, cliente_id: int, data_contratacao: date, valor: str = "1000.00",
                 prazo: int = 12, produto_id: int = 2, taxa: str = "0.0300",
                 atrasos: dict[int, int | None] | None = None) -> int:
        """Contrato com `prazo` parcelas mensais; `atrasos[n]` = dias de atraso do pagamento da
        parcela `n` (`None`: nunca paga). As demais são pagas no vencimento."""
        atrasos = atrasos or {}
        proposta_id = self.proposta(cliente_id, datetime.combine(data_contratacao,
                                                                datetime.min.time()), produto_id)
        contrato_id = next(self._ids["contrato"])
        valor_parcela = (Decimal(valor) * (1 + Decimal(taxa)) / prazo).quantize(Decimal("0.01"))
        parcelas = []
        for numero in range(1, prazo + 1):
            vencimento = somar_meses(data_contratacao, numero)
            atraso = atrasos.get(numero, 0)
            pago_em = None if atraso is None else vencimento + timedelta(days=atraso)
            if pago_em is not None and pago_em > self.ate:
                pago_em = None
            parcelas.append((numero, vencimento, pago_em))
        status = "liquidado" if all(p[2] for p in parcelas) else "ativo"
        baixa = self._dia_da_baixa(parcelas)
        if baixa is not None and baixa <= self.ate:
            status = "baixado_prejuizo"
            # Depois da baixa o simulador não recebe mais pagamentos do contrato.
            parcelas = [(n, v, p if p is not None and p < baixa else None)
                        for n, v, p in parcelas]
        if status == "liquidado":
            dia_status = max(p[2] for p in parcelas)
        else:
            dia_status = baixa if status == "baixado_prejuizo" else data_contratacao
        self.evento("contrato", {
            "contrato_id": contrato_id, "proposta_id": proposta_id, "cliente_id": cliente_id,
            "produto_id": produto_id, "valor_principal": Decimal(valor),
            "taxa_juros_mensal": Decimal(taxa), "prazo_meses": prazo,
            "data_contratacao": data_contratacao, "saldo_devedor": Decimal(valor),
            "status": status, "atualizado_em": datetime.combine(dia_status, datetime.min.time()),
        }, dia=dia_status)
        for numero, vencimento, pago_em in parcelas:
            parcela_id = next(self._ids["parcela"])
            self.evento("parcela", {
                "parcela_id": parcela_id, "contrato_id": contrato_id, "numero": numero,
                "data_vencimento": vencimento, "valor_parcela": valor_parcela,
                "valor_pago": valor_parcela if pago_em else Decimal("0.00"),
                "status": ("paga" if pago_em <= vencimento else "paga_atraso") if pago_em
                else ("vencida" if vencimento <= self.ate else "aberta"),
                "data_pagamento": pago_em,
            }, dia=pago_em or data_contratacao)
            if pago_em:
                self.evento("pagamento", {
                    "pagamento_id": next(self._ids["pagamento"]), "parcela_id": parcela_id,
                    "valor": valor_parcela, "meio": "pix",
                    "pago_em": datetime.combine(pago_em, datetime.min.time()),
                }, dia=pago_em)
        return contrato_id

    def _dia_da_baixa(self, parcelas: list[tuple[int, date, date | None]]) -> date | None:
        dias = [v + timedelta(days=self.dias_baixa + 1) for _, v, p in parcelas
                if p is None or p > v + timedelta(days=self.dias_baixa + 1)]
        return min(dias) if dias else None

    def calendario(self, inicio: date, fim: date) -> None:
        dia = inicio
        while dia <= fim:
            self.evento("calendario_operacional", {
                "data_referencia": dia, "fechado_em": datetime.combine(dia, datetime.min.time()),
            }, dia=dia)
            dia += timedelta(days=1)

    def arquivo(self, spark: Any, tabela: str) -> Any:
        """As linhas da tabela como o arquivo as entrega (com `op`)."""
        return criar_df(spark, self.linhas[tabela], TABELAS[tabela].ddl(com_op=True))

    def estado(self, spark: Any) -> dict[str, Any]:
        """O estado atual de cada tabela: a versão mais nova por chave, sem as apagadas."""
        saida = {}
        for nome, tabela in TABELAS.items():
            ultimas: dict[Any, dict[str, Any]] = {}
            for linha in sorted(self.linhas[nome], key=lambda r: (r["commit_em"], r["lsn"])):
                ultimas[linha[tabela.chave]] = linha
            vivas = [{k: v for k, v in r.items() if k != "op"} for r in ultimas.values()
                     if r["op"] != "d"]
            saida[nome] = criar_df(spark, vivas, tabela.ddl())
        return saida


@pytest.fixture
def historico() -> HistoricoFake:
    return HistoricoFake()
