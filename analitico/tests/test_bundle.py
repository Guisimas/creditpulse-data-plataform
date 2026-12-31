"""Bundle do Databricks: regras dos jobs, validação por schema (sem login) e o wheel."""

from __future__ import annotations

import copy
import json
import zipfile
from pathlib import Path

import pytest
import yaml

from analitico import bundle

REAL = yaml.safe_load(bundle.BUNDLE.read_text(encoding="utf-8"))


def test_bundle_versionado_segue_as_regras():
    assert bundle.conferir_regras(REAL) == []


@pytest.mark.parametrize(
    ("mudar", "trecho"),
    [
        (lambda b: b["resources"]["jobs"]["carga_diaria"].update(
            schedule={"quartz_cron_expression": "0 0 5 * * ?", "timezone_id": "UTC"}),
         "sem schedule"),
        (lambda b: b["resources"]["jobs"]["carga_diaria"].update(max_concurrent_runs=2),
         "max_concurrent_runs"),
        (lambda b: b["resources"]["jobs"]["treino_pd"].update(timeout_seconds=7200),
         "timeout_seconds"),
        (lambda b: b["resources"]["jobs"]["carga_diaria"]["tasks"][0].update(max_retries=3),
         "nova tentativa"),
        (lambda b: b["resources"]["jobs"]["carga_diaria"]["tasks"][0].pop(
            "disable_auto_optimization"), "disable_auto_optimization"),
        (lambda b: b["resources"]["jobs"]["carga_diaria"]["environments"][0]["spec"].update(
            environment_version="2"), "ambiente serverless"),
        (lambda b: b["resources"]["jobs"]["carga_diaria"]["tasks"][0].update(
            new_cluster={"num_workers": 1}), "só serverless"),
        (lambda b: b["resources"]["jobs"].pop("treino_pd"), "jobs esperados"),
    ],
)
def test_regra_violada_e_apontada(mudar, trecho):
    alterado = copy.deepcopy(REAL)
    mudar(alterado)
    assert any(trecho in erro for erro in bundle.conferir_regras(alterado))


def _schema(tmp_path: Path) -> Path:
    # Um pedaço do schema do bundle, só para provar que a validação reprova sem login.
    arquivo = tmp_path / "schema.json"
    arquivo.write_text(json.dumps({
        "type": "object",
        "properties": {"bundle": {"type": "object", "required": ["name"]},
                       "resources": {"type": "object"}, "targets": {"type": "object"}},
        "additionalProperties": False,
    }), encoding="utf-8")
    return arquivo


def test_validacao_pelo_schema(tmp_path):
    schema = _schema(tmp_path)
    assert bundle.validar_schema(bundle.BUNDLE, schema)[0]
    ruim = tmp_path / "databricks.yml"
    ruim.write_text(yaml.safe_dump({**REAL, "extra": 1}), encoding="utf-8")
    valido, mensagem = bundle.validar_schema(ruim, schema)
    assert not valido and "extra" in mensagem
    assert bundle.main(["--conferir", "--schema", str(schema)]) == 0


def test_sem_cli_e_pre_condicao(monkeypatch):
    monkeypatch.setattr(bundle.shutil, "which", lambda _: None)
    assert bundle.main(["--conferir"]) == 2


def test_wheel_sem_testes_e_com_a_configuracao(tmp_path):
    wheel = bundle.empacotar(tmp_path / "dist")
    nomes = zipfile.ZipFile(wheel).namelist()
    assert "analitico/jobs/carga.py" in nomes and "analitico/carga.toml" in nomes
    assert not [n for n in nomes if "/tests/" in n or "__pycache__" in n]
    pontos = zipfile.ZipFile(wheel).read(
        next(n for n in nomes if n.endswith("entry_points.txt"))).decode()
    assert "creditpulse-carga = analitico.jobs.carga:main" in pontos
    assert wheel.name.startswith(f"{bundle.PACOTE}-{bundle.VERSAO_BASE}+")
