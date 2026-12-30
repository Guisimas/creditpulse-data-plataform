"""Escoragem: data de referência, contratos escorados, PD com 6 casas e faixa nas fronteiras."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

import numpy as np
import pandas as pd
import pytest

from analitico import escoragem, features
from analitico.modelo import COLUNAS
from analitico.tests.conftest import HistoricoFake

CORTES = (0.05, 0.20)


class ModeloFixo:
    def __init__(self, probabilidades):
        self.probabilidades = list(probabilidades)

    def predict_proba(self, x):
        assert list(x.columns) == COLUNAS
        p = np.array(self.probabilidades[: len(x)])
        return np.column_stack([1 - p, p])


def _features(n):
    linha = {c: 0.0 for c in COLUNAS} | {"modalidade": "pessoal", "regiao": "SE"}
    return pd.DataFrame([{**linha, "contrato_id": i + 1} for i in range(n)])


def test_data_de_referencia_e_o_ultimo_dia_fechado(spark):
    historico = HistoricoFake()
    historico.calendario(date(2025, 1, 1), date(2025, 4, 17))
    estado = historico.estado(spark)
    assert escoragem.data_referencia(estado["calendario_operacional"]) == date(2025, 4, 17)


def test_escora_so_contratos_na_carteira_na_data(spark):
    historico = HistoricoFake(ate=date(2025, 6, 30))
    ativo = historico.contrato(historico.cliente(), date(2025, 3, 1))
    historico.contrato(historico.cliente(), date(2025, 1, 5), prazo=2)  # liquidado em 05/03
    historico.contrato(historico.cliente(), date(2025, 7, 1))  # depois da data
    para_escorar = features.para_escorar(historico.estado(spark), date(2025, 6, 30), 180)
    tabela = para_escorar.toPandas()
    linhas = escoragem.escorar(tabela, escoragem.ModeloEmUso(ModeloFixo([0.1]), "m/3"), CORTES,
                               date(2025, 6, 30))
    assert [(c, d, v) for c, d, _, _, v in linhas] == [(ativo, date(2025, 6, 30), "m/3")]


@pytest.mark.parametrize(
    ("p", "pd_esperado", "faixa"),
    [
        (0.0, Decimal("0.000000"), "baixo"),
        (0.0499994, Decimal("0.049999"), "baixo"),
        (0.0499996, Decimal("0.050000"), "medio"),  # a faixa sai do PD gravado
        (0.05, Decimal("0.050000"), "medio"),
        (0.1999999, Decimal("0.200000"), "alto"),
        (0.2, Decimal("0.200000"), "alto"),
        (1.0, Decimal("1.000000"), "alto"),
    ],
)
def test_pd_com_6_casas_e_faixa_nas_fronteiras(p, pd_esperado, faixa):
    [linha] = escoragem.escorar(_features(1), escoragem.ModeloEmUso(ModeloFixo([p]), "m/1"),
                                CORTES, date(2025, 5, 1))
    assert linha[2] == pd_esperado and linha[2].as_tuple().exponent == -6
    assert linha[3] == faixa


def test_resumo_para_o_log():
    linhas = escoragem.escorar(_features(3), escoragem.ModeloEmUso(
        ModeloFixo([0.01, 0.1, 0.5]), "m/1"), CORTES, date(2025, 5, 1))
    assert escoragem.resumo(linhas) == {
        "contratos": 3, "pd_medio": pytest.approx(0.203333, abs=1e-6),
        "por_faixa": {"baixo": 1, "medio": 1, "alto": 1}}


def test_sem_alias_em_uso_e_sem_modelo_em_uso(monkeypatch):
    mlflow = pytest.importorskip("mlflow")
    from mlflow.exceptions import MlflowException

    class Cliente:
        def get_model_version_by_alias(self, nome, alias):
            raise MlflowException(f"alias {alias} não existe")

    monkeypatch.setattr(mlflow, "MlflowClient", Cliente)
    monkeypatch.setattr(mlflow, "set_registry_uri", lambda _: None)
    with pytest.raises(escoragem.SemModeloEmUso, match="sem_modelo_em_uso"):
        escoragem.RegistroMlflow().carregar()


def test_versao_modelo_cabe_na_coluna():
    assert len(escoragem.versao_modelo(escoragem.NOME_MODELO, 999)) <= 60
