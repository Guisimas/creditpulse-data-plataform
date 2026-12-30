"""Modelo de PD: divisão temporal, métricas, decisão de promoção e registro no MLflow."""

from __future__ import annotations

from datetime import date

import numpy as np
import pandas as pd
import pytest

from analitico import modelo
from analitico.calendario import fim_do_mes, somar_meses


def _retratos(datas: int = 5, por_data: int = 400, semente: int = 7) -> pd.DataFrame:
    """Retratos sintéticos: o risco sobe com o atraso e com o score baixo no Nordeste (uma
    interação que as árvores pegam e a regressão linear não)."""
    sorteio = np.random.default_rng(semente)
    linhas = []
    for i in range(datas):
        t = fim_do_mes(somar_meses(date(2025, 1, 31), i))
        for _ in range(por_data):
            regiao = sorteio.choice(["N", "NE", "CO", "SE", "S"])
            score = float(sorteio.integers(300, 900))
            atraso = float(sorteio.choice([0, 0, 0, 5, 20, 45, 75]))
            # Não monotônico no score e só numa região: a regressão linear não representa.
            faixa_ruim = regiao == "NE" and 450 <= score < 650
            logito = -3.0 + 0.03 * atraso + (3.0 if faixa_ruim else 0.0)
            linhas.append({
                "data_observacao": t, "contrato_id": len(linhas) + 1,
                "modalidade": sorteio.choice(["consignado", "pessoal", "cartao"]),
                "regiao": regiao, "prazo_meses": float(sorteio.choice([6, 12, 24])),
                "taxa_juros_mensal": float(sorteio.uniform(0.01, 0.06)),
                "mob": float(sorteio.integers(0, 12)), "dias_atraso": atraso,
                "dias_atraso_max": atraso, "qtd_propostas_24h": float(sorteio.integers(0, 3)),
                "comprometimento_renda": float(sorteio.uniform(0, 0.6)),
                "saldo_total": float(sorteio.uniform(500, 20000)), "score_bureau": score,
                "renda_mensal": float(sorteio.uniform(1500, 15000)),
                "rotulo": int(sorteio.random() < 1 / (1 + np.exp(-logito))),
            })
    return pd.DataFrame(linhas)


def test_divisao_temporal_com_cerca_de_60_por_cento_no_treino():
    divisao = modelo.dividir(_retratos(datas=5, por_data=50), 0.6)
    assert divisao.datas_treino == [date(2025, 1, 31), date(2025, 2, 28), date(2025, 3, 31)]
    assert divisao.datas_teste == [date(2025, 4, 30), date(2025, 5, 31)]
    assert max(divisao.treino["data_observacao"]) < min(divisao.teste["data_observacao"])


def test_menos_de_duas_datas_de_teste_e_sessao_curta():
    # Três datas: uma de treino e duas de teste, o mínimo.
    assert len(modelo.dividir(_retratos(datas=3, por_data=50), 0.6).datas_teste) == 2
    with pytest.raises(modelo.TreinoImpossivel, match="sessão ao vivo curta"):
        modelo.dividir(_retratos(datas=2, por_data=50), 0.6)


def test_metricas_dos_dois_modelos_e_sementes_fixas():
    retratos = _retratos(datas=4, por_data=1000)
    resultado = modelo.treinar(retratos, 0.6, semente=20261229)
    for avaliacao in (resultado.base, resultado.candidato):
        m = avaliacao.metricas
        assert set(m) == {"auc_teste", "gini_teste", "brier_teste", "ece_teste",
                          "taxa_evento_treino", "taxa_evento_teste"}
        assert m["gini_teste"] == pytest.approx(2 * m["auc_teste"] - 1)
        assert 0.5 < m["auc_teste"] <= 1 and 0 <= m["brier_teste"] <= 1
        assert 0 <= m["ece_teste"] <= 1 and avaliacao.curva
        assert sum(c["retratos"] for c in avaliacao.curva) == len(resultado.divisao.teste)
    assert resultado.candidato.metricas["auc_teste"] > resultado.base.metricas["auc_teste"]
    assert resultado.promover
    de_novo = modelo.treinar(retratos, 0.6, semente=20261229)
    assert de_novo.candidato.metricas == resultado.candidato.metricas
    assert de_novo.base.metricas == resultado.base.metricas


def test_promocao_so_com_auc_estritamente_maior():
    assert modelo.decidir(0.70, 0.71)
    assert not modelo.decidir(0.70, 0.70)
    assert not modelo.decidir(0.70, 0.69)


def test_calibracao_em_10_faixas():
    y = np.array([0, 0, 1, 1])
    p = np.array([0.05, 0.05, 0.95, 0.95])
    erro, curva = modelo.calibracao(y, p)
    assert erro == pytest.approx(0.05)
    assert [c["faixa"] for c in curva] == [0, 9]
    assert modelo.calibracao(np.array([1]), np.array([1.0]))[1][0]["faixa"] == 9


def test_registro_no_mlflow_com_dois_filhos(tmp_path, monkeypatch):
    mlflow = pytest.importorskip("mlflow")
    # No Databricks o rastreio é o do workspace; aqui, uma pasta temporária.
    monkeypatch.setenv("MLFLOW_ALLOW_FILE_STORE", "true")
    mlflow.set_tracking_uri((tmp_path / "mlruns").as_uri())
    resultado = modelo.treinar(_retratos(datas=4, por_data=150), 0.6, semente=1)
    ids = modelo.registrar_runs(resultado, mlflow, "pd_contrato_teste")
    cliente = mlflow.tracking.MlflowClient()
    pai = cliente.get_run(ids["pai"])
    assert pai.data.tags["promovido"] == str(resultado.promover).lower()
    assert pai.data.params["datas_teste"] == "2025-03-31,2025-04-30"
    for nome in (modelo.BASE, modelo.CANDIDATO):
        filho = cliente.get_run(ids[nome])
        assert filho.data.tags["mlflow.parentRunId"] == ids["pai"]
        assert set(filho.data.metrics) == set(resultado.base.metricas)
        artefatos = {a.path for a in cliente.list_artifacts(ids[nome])}
        assert artefatos == {"calibracao.csv", "calibracao.png"}
    assert cliente.get_run(ids[modelo.BASE]).data.tags["promovido"] == "false"
