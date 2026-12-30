"""Escoragem diária: PD de cada contrato na carteira na data de referência.

A data de referência é o último dia simulado processado (o maior dia fechado do calendário no
estado). O modelo vem do alias `em_uso` no Unity Catalog; sem ele, a carga falha com
`sem_modelo_em_uso` antes de gravar qualquer tabela. O PD é arredondado a 6 casas e a faixa de
risco sai do PD arredondado, pelos cortes de `carga.toml`: `baixo` abaixo do primeiro, `medio` até
o segundo (exclusive), `alto` a partir dele.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Protocol

from analitico.modelo import COLUNAS

NOME_MODELO = "workspace.creditpulse.pd_contrato"
ALIAS = "em_uso"
_CASAS = Decimal("0.000001")


class SemModeloEmUso(Exception):
    def __init__(self, detalhe: str = "") -> None:
        super().__init__(f"sem_modelo_em_uso: o modelo {NOME_MODELO} não tem o alias {ALIAS}"
                         + (f" ({detalhe})" if detalhe else ""))


@dataclass(frozen=True)
class ModeloEmUso:
    modelo: Any
    versao_modelo: str


class Registro(Protocol):
    def carregar(self) -> ModeloEmUso: ...


class RegistroMlflow:
    """O modelo do alias `em_uso` no registro do Unity Catalog."""

    def __init__(self, nome: str = NOME_MODELO) -> None:
        self.nome = nome

    def carregar(self) -> ModeloEmUso:
        import mlflow
        from mlflow.exceptions import MlflowException

        mlflow.set_registry_uri("databricks-uc")
        try:
            versao = mlflow.MlflowClient().get_model_version_by_alias(self.nome, ALIAS).version
        except MlflowException as erro:
            raise SemModeloEmUso(type(erro).__name__) from erro
        modelo = mlflow.sklearn.load_model(f"models:/{self.nome}/{versao}")
        return ModeloEmUso(modelo, versao_modelo(self.nome, versao))


def versao_modelo(nome: str, versao: Any) -> str:
    return f"{nome}/{versao}"


def data_referencia(calendario: Any) -> date | None:
    """O último dia fechado do calendário no estado."""
    from pyspark.sql import functions as F

    return calendario.agg(F.max("data_referencia")).first()[0]


def faixa_risco(pd: Decimal, cortes: tuple[float, float]) -> str:
    baixo, alto = (Decimal(str(c)) for c in cortes)
    if pd < baixo:
        return "baixo"
    return "medio" if pd < alto else "alto"


def arredondar(p: float) -> Decimal:
    valor = Decimal(repr(float(p))).quantize(_CASAS, ROUND_HALF_UP)
    return min(max(valor, Decimal("0.000000")), Decimal("1.000000"))


def escorar(features: Any, em_uso: ModeloEmUso, cortes: tuple[float, float],
            data_ref: date) -> list[tuple]:
    """Linhas de `serving.pd_contrato` na ordem das colunas, sem o horário."""
    if len(features) == 0:
        return []
    probabilidades = em_uso.modelo.predict_proba(features[COLUNAS])[:, 1]
    linhas = []
    for contrato_id, p in zip(features["contrato_id"], probabilidades, strict=True):
        pd = arredondar(p)
        linhas.append((int(contrato_id), data_ref, pd, faixa_risco(pd, cortes),
                       em_uso.versao_modelo))
    return linhas


def resumo(linhas: list[tuple]) -> dict[str, Any]:
    """Para o log `escoragem`: contratos, PD médio e contagem por faixa."""
    por_faixa = {f: sum(1 for linha in linhas if linha[3] == f) for f in ("baixo", "medio", "alto")}
    medio = float(sum(linha[2] for linha in linhas) / len(linhas)) if linhas else None
    return {"contratos": len(linhas), "pd_medio": medio, "por_faixa": por_faixa}
