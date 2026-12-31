"""Treino e avaliação do modelo de PD: regressão logística base contra árvores (gradient boosting).

A divisão é temporal pela data do retrato: as datas mais antigas (cerca de 60%) no treino, as mais
recentes no teste. Os dois modelos são avaliados no teste com AUC, Gini (2·AUC − 1), Brier e erro
de calibração em 10 faixas. O candidato só é promovido se o AUC dele for estritamente maior que o
da base. Sementes fixas: o mesmo histórico dá o mesmo resultado.
"""

from __future__ import annotations

import json
import tempfile
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

import numpy as np

from analitico.features import CATEGORICAS, NUMERICAS

COLUNAS = [*CATEGORICAS, *NUMERICAS]
BASE = "base_logistica"
CANDIDATO = "candidato_arvores"
FAIXAS_CALIBRACAO = 10
MIN_DATAS_TESTE = 2


class TreinoImpossivel(Exception):
    pass


@dataclass(frozen=True)
class Divisao:
    datas_treino: list[date]
    datas_teste: list[date]
    treino: Any
    teste: Any


@dataclass
class Avaliacao:
    nome: str
    modelo: Any
    parametros: dict[str, Any]
    metricas: dict[str, float]
    curva: list[dict[str, float]] = field(default_factory=list)


@dataclass
class Resultado:
    divisao: Divisao
    base: Avaliacao
    candidato: Avaliacao
    semente: int

    @property
    def promover(self) -> bool:
        return decidir(self.base.metricas["auc_teste"], self.candidato.metricas["auc_teste"])


def decidir(auc_base: float, auc_candidato: float) -> bool:
    """O candidato só vence com AUC estritamente maior."""
    return auc_candidato > auc_base


def dividir(retratos: Any, fracao: float) -> Divisao:
    datas = sorted(retratos["data_observacao"].unique())
    n_treino = int(len(datas) * fracao)
    treino, teste = datas[:n_treino], datas[n_treino:]
    if len(teste) < MIN_DATAS_TESTE or not treino:
        raise TreinoImpossivel(
            f"sessão ao vivo curta: {len(datas)} datas de observação com 12 meses completos "
            f"({len(treino)} de treino, {len(teste)} de teste; o teste precisa de "
            f"{MIN_DATAS_TESTE}). Deixe a sessão ao vivo rodar mais dias simulados.")
    partes = []
    for grupo in (treino, teste):
        parte = retratos[retratos["data_observacao"].isin(grupo)]
        if parte["rotulo"].nunique() < 2:
            raise TreinoImpossivel("as datas de treino ou de teste não têm as duas classes do "
                                   "rótulo: não há como medir o AUC")
        partes.append(parte)
    return Divisao([_dia(d) for d in treino], [_dia(d) for d in teste], *partes)


def _dia(valor: Any) -> date:
    return valor if isinstance(valor, date) and not hasattr(valor, "hour") else valor.date()


def montar_base(semente: int) -> Any:
    from sklearn.compose import ColumnTransformer
    from sklearn.impute import SimpleImputer
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import OneHotEncoder, StandardScaler

    numericas = Pipeline([("imputar", SimpleImputer(strategy="median")),
                          ("padronizar", StandardScaler())])
    preparo = ColumnTransformer([
        ("categoricas", OneHotEncoder(handle_unknown="ignore"), list(CATEGORICAS)),
        ("numericas", numericas, list(NUMERICAS)),
    ])
    return Pipeline([("preparo", preparo),
                     ("modelo", LogisticRegression(max_iter=2000, random_state=semente))])


def montar_candidato(semente: int) -> Any:
    from sklearn.compose import ColumnTransformer
    from sklearn.ensemble import HistGradientBoostingClassifier
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import OrdinalEncoder

    preparo = ColumnTransformer([
        ("categoricas", OrdinalEncoder(handle_unknown="use_encoded_value", unknown_value=np.nan,
                                       encoded_missing_value=np.nan), list(CATEGORICAS)),
        ("numericas", "passthrough", list(NUMERICAS)),
    ])
    arvores = HistGradientBoostingClassifier(
        categorical_features=list(range(len(CATEGORICAS))), learning_rate=0.05, max_iter=200,
        max_leaf_nodes=15, min_samples_leaf=40, l2_regularization=1.0, early_stopping=False,
        random_state=semente)
    return Pipeline([("preparo", preparo), ("modelo", arvores)])


def calibracao(y: Any, p: Any) -> tuple[float, list[dict[str, float]]]:
    """Erro de calibração esperado (10 faixas de largura igual) e a curva por faixa."""
    y, p = np.asarray(y, dtype=float), np.asarray(p, dtype=float)
    faixas = np.minimum((p * FAIXAS_CALIBRACAO).astype(int), FAIXAS_CALIBRACAO - 1)
    erro, curva = 0.0, []
    for faixa in range(FAIXAS_CALIBRACAO):
        dentro = faixas == faixa
        if not dentro.any():
            continue
        prevista, observada = float(p[dentro].mean()), float(y[dentro].mean())
        erro += dentro.mean() * abs(prevista - observada)
        curva.append({"faixa": faixa, "pd_media": prevista, "taxa_observada": observada,
                      "retratos": int(dentro.sum())})
    return float(erro), curva


def avaliar(nome: str, modelo: Any, divisao: Divisao) -> Avaliacao:
    from sklearn.metrics import brier_score_loss, roc_auc_score

    modelo.fit(divisao.treino[COLUNAS], divisao.treino["rotulo"])
    p = modelo.predict_proba(divisao.teste[COLUNAS])[:, 1]
    y = divisao.teste["rotulo"].to_numpy()
    auc = float(roc_auc_score(y, p))
    ece, curva = calibracao(y, p)
    parametros = {k: v for k, v in modelo.named_steps["modelo"].get_params().items()
                  if isinstance(v, (int, float, str, bool)) or v is None}
    return Avaliacao(nome, modelo, parametros, {
        "auc_teste": auc, "gini_teste": 2 * auc - 1,
        "brier_teste": float(brier_score_loss(y, p)), "ece_teste": ece,
        "taxa_evento_treino": float(divisao.treino["rotulo"].mean()),
        "taxa_evento_teste": float(y.mean()),
    }, curva)


def treinar(retratos: Any, fracao: float, semente: int) -> Resultado:
    divisao = dividir(retratos, fracao)
    return Resultado(divisao, avaliar(BASE, montar_base(semente), divisao),
                     avaliar(CANDIDATO, montar_candidato(semente), divisao), semente)


def _artefatos_calibracao(avaliacao: Avaliacao, pasta: Path) -> list[Path]:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    csv = pasta / "calibracao.csv"
    linhas = ["faixa,pd_media,taxa_observada,retratos"] + [
        f"{c['faixa']},{c['pd_media']:.6f},{c['taxa_observada']:.6f},{c['retratos']}"
        for c in avaliacao.curva]
    csv.write_text("\n".join(linhas) + "\n", encoding="utf-8")
    figura, eixo = plt.subplots(figsize=(5, 5))
    eixo.plot([0, 1], [0, 1], linestyle="--", color="grey", label="calibração perfeita")
    eixo.plot([c["pd_media"] for c in avaliacao.curva],
              [c["taxa_observada"] for c in avaliacao.curva], marker="o", label=avaliacao.nome)
    eixo.set_xlabel("PD média prevista")
    eixo.set_ylabel("taxa de evento observada")
    eixo.set_title(f"Calibração no teste: {avaliacao.nome}")
    eixo.legend()
    png = pasta / "calibracao.png"
    figura.savefig(png, dpi=100, bbox_inches="tight")
    plt.close(figura)
    return [csv, png]


def registrar_runs(resultado: Resultado, mlflow: Any, experimento: str) -> dict[str, str]:
    """Um run pai com os dois filhos no experimento; devolve os ids dos runs."""
    mlflow.set_experiment(experimento)
    divisao = resultado.divisao
    comuns = {
        "datas_treino": ",".join(d.isoformat() for d in divisao.datas_treino),
        "datas_teste": ",".join(d.isoformat() for d in divisao.datas_teste),
        "semente": resultado.semente,
        "retratos_treino": len(divisao.treino), "retratos_teste": len(divisao.teste),
    }
    ids = {}
    with mlflow.start_run(run_name="treino_pd") as pai:
        ids["pai"] = pai.info.run_id
        mlflow.log_params(comuns)
        for avaliacao in (resultado.base, resultado.candidato):
            with mlflow.start_run(run_name=avaliacao.nome, nested=True) as filho:
                ids[avaliacao.nome] = filho.info.run_id
                mlflow.log_params({**comuns, **{f"modelo_{k}": v
                                                for k, v in avaliacao.parametros.items()}})
                mlflow.log_metrics(avaliacao.metricas)
                with tempfile.TemporaryDirectory(prefix="calibracao-") as pasta:
                    for arquivo in _artefatos_calibracao(avaliacao, Path(pasta)):
                        mlflow.log_artifact(str(arquivo))
                mlflow.set_tag("promovido", str(avaliacao.nome == CANDIDATO
                                                and resultado.promover).lower())
        mlflow.log_metrics({"auc_base": resultado.base.metricas["auc_teste"],
                            "auc_candidato": resultado.candidato.metricas["auc_teste"]})
        mlflow.set_tag("promovido", str(resultado.promover).lower())
        mlflow.set_tag("metricas", json.dumps({
            "base": resultado.base.metricas["auc_teste"],
            "candidato": resultado.candidato.metricas["auc_teste"]}))
    return ids
