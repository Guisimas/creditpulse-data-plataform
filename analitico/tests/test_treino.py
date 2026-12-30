"""Job de treino: plano das datas pelo estado, treino, registro da versão e alias."""

from __future__ import annotations

from datetime import date

import pytest

from analitico import escoragem, modelo
from analitico.config import Config
from analitico.jobs import treino
from analitico.tests.conftest import HistoricoFake
from analitico.tests.test_modelo import _retratos


def test_plano_pelas_datas_do_estado(spark):
    historico = HistoricoFake(ate=date(2026, 4, 30))
    historico.calendario(date(2025, 1, 1), date(2026, 4, 30))
    for i in range(12):
        historico.contrato(historico.cliente(), date(2024, 12, 1 + i), prazo=24,
                           atrasos={3: None} if i % 4 == 0 else {})
    estado = historico.estado(spark)
    observacoes, ultimo = treino.datas(estado, Config())
    assert ultimo == date(2026, 4, 30)
    assert observacoes == [date(2025, 1, 31), date(2025, 2, 28), date(2025, 3, 31),
                           date(2025, 4, 30)]
    plano = treino.planejar(treino.montar_retratos(estado, Config()), Config())
    assert plano["datas_treino"] == ["2025-01-31", "2025-02-28"]
    assert plano["datas_teste"] == ["2025-03-31", "2025-04-30"]
    assert plano["retratos"]["2025-01-31"] == 12


def test_sem_fim_de_mes_com_horizonte_e_sessao_curta(spark):
    historico = HistoricoFake(ate=date(2025, 6, 30))
    historico.calendario(date(2025, 1, 1), date(2025, 6, 30))
    historico.contrato(historico.cliente(), date(2025, 1, 5))
    with pytest.raises(modelo.TreinoImpossivel, match="sessão ao vivo curta"):
        treino.montar_retratos(historico.estado(spark), Config())


class ClienteRegistro:
    def __init__(self):
        self.aliases = []

    def set_registered_model_alias(self, nome, alias, versao):
        self.aliases.append((nome, alias, versao))


class MlflowParcial:
    """O MLflow de verdade (rastreio em pasta), com o registro de modelos falso."""

    def __init__(self, real, log_model, cliente):
        self._real = real
        self.sklearn = type("Sklearn", (), {"log_model": staticmethod(log_model)})()
        self.MlflowClient = lambda: cliente

    def __getattr__(self, nome):
        return getattr(self._real, nome)


@pytest.fixture
def mlflow_local(tmp_path, monkeypatch):
    mlflow = pytest.importorskip("mlflow")
    monkeypatch.setenv("MLFLOW_ALLOW_FILE_STORE", "true")
    mlflow.set_tracking_uri((tmp_path / "mlruns").as_uri())
    return mlflow


def test_candidato_vencedor_e_registrado_e_recebe_o_alias(mlflow_local):
    registros = []
    cliente = ClienteRegistro()

    def log_model(modelo_sk, name, signature, input_example, registered_model_name):
        registros.append((name, registered_model_name, signature))
        return type("Info", (), {"registered_model_version": "7"})()

    mlflow = MlflowParcial(mlflow_local, log_model, cliente)
    saida = treino.treinar(_retratos(datas=4, por_data=1000), Config(), mlflow,
                           experimento="pd_teste")
    assert saida["promovido"] and saida["auc_candidato"] > saida["auc_base"]
    assert saida["versao"] == "workspace.creditpulse.pd_contrato/7"
    [(nome, registrado, assinatura)] = registros
    assert (nome, registrado) == ("modelo", escoragem.NOME_MODELO)
    assert [c.name for c in assinatura.inputs] == modelo.COLUNAS
    assert cliente.aliases == [(escoragem.NOME_MODELO, "em_uso", "7")]


def test_sem_vitoria_nada_e_registrado(mlflow_local, monkeypatch):
    monkeypatch.setattr(modelo, "decidir", lambda base, candidato: False)
    mlflow = MlflowParcial(mlflow_local, lambda *a, **k: pytest.fail("não deveria registrar"),
                           ClienteRegistro())
    saida = treino.treinar(_retratos(datas=4, por_data=300), Config(), mlflow,
                           experimento="pd_teste")
    assert saida["promovido"] is False and saida["versao"] is None
