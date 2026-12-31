"""Bundle do Databricks (`databricks/databricks.yml`): conferência sem login e empacotamento.

Uso:
- `python -m analitico.bundle --conferir [--schema ARQUIVO]` (`make analitico-conferir-bundle`, CI):
  valida o arquivo contra o schema do bundle (`databricks bundle schema`, que não pede login) e
  confere as regras dos jobs: os dois jobs, sem agendamento, serverless no ambiente 4, prazo de
  60 min, uma execução por vez e sem nova tentativa automática.
- `python -m analitico.bundle --empacotar` (`make analitico-publicar`): monta o wheel do pacote
  `analitico` (sem os testes, com `carga.toml`) em `databricks/dist/`.

Saída: 0 sucesso, 1 regra violada, 2 pré-condição (CLI ausente).
"""

from __future__ import annotations

import argparse
import hashlib
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

import yaml

from analitico.log_json import Log

RAIZ = Path(__file__).resolve().parents[1]
BUNDLE = RAIZ / "databricks" / "databricks.yml"
DIST = RAIZ / "databricks" / "dist"
CONFIG = RAIZ / "databricks" / "config" / "carga.toml"
PACOTE = "creditpulse_analitico"
VERSAO_BASE = "0.6.0"
JOBS = {
    "carga_diaria": ("creditpulse-carga-diaria", "creditpulse-carga", {"forcar_data_referencia"}),
    "treino_pd": ("creditpulse-treino-pd", "creditpulse-treino", {"modo"}),
}
DEPENDENCIAS = {"./dist/*.whl", "azure-storage-file-datalake>=12.16", "azure-identity>=1.17",
                "psycopg[binary]>=3.2", "mlflow-skinny>=3.1,<4"}
PRAZO_S = 3600

log = Log()


class PreCondicao(Exception):
    pass


def conferir_regras(bundle: dict[str, Any]) -> list[str]:
    """As regras dos jobs que o schema não expressa; devolve as violações."""
    erros = []
    jobs = bundle.get("resources", {}).get("jobs", {})
    if set(jobs) != set(JOBS):
        erros.append(f"jobs esperados {sorted(JOBS)}, encontrados {sorted(jobs)}")
    for chave, (nome, entrada, parametros) in JOBS.items():
        job = jobs.get(chave)
        if not job:
            continue
        if job.get("name") != nome:
            erros.append(f"{chave}: nome deve ser {nome}")
        for proibido in ("schedule", "trigger", "continuous"):
            if proibido in job:
                erros.append(f"{chave}: sem {proibido} (quem dispara é o orquestrador da VM)")
        if job.get("max_concurrent_runs") != 1:
            erros.append(f"{chave}: max_concurrent_runs deve ser 1")
        if job.get("timeout_seconds") != PRAZO_S:
            erros.append(f"{chave}: timeout_seconds deve ser {PRAZO_S}")
        if {p["name"] for p in job.get("parameters", [])} != parametros:
            erros.append(f"{chave}: parâmetros devem ser {sorted(parametros)}")
        ambientes = {a["environment_key"]: a["spec"] for a in job.get("environments", [])}
        for tarefa in job.get("tasks", []):
            if tarefa.get("max_retries", 0) != 0:
                erros.append(f"{chave}: sem nova tentativa automática")
            if tarefa.get("disable_auto_optimization") is not True:
                erros.append(f"{chave}: sem disable_auto_optimization, o serverless repete a tarefa "
                             "que falhou")
            if tarefa.get("timeout_seconds") != PRAZO_S:
                erros.append(f"{chave}: a tarefa também tem prazo de {PRAZO_S} s")
            if "new_cluster" in tarefa or "existing_cluster_id" in tarefa or "job_cluster_key" \
                    in tarefa:
                erros.append(f"{chave}: só serverless")
            roda = tarefa.get("python_wheel_task", {})
            if (roda.get("package_name"), roda.get("entry_point")) != (PACOTE, entrada):
                erros.append(f"{chave}: deve rodar {PACOTE}:{entrada}")
            spec = ambientes.get(tarefa.get("environment_key"), {})
            if str(spec.get("environment_version")) != "4":
                erros.append(f"{chave}: ambiente serverless deve ser o 4")
            if set(spec.get("dependencies", [])) != DEPENDENCIAS:
                erros.append(f"{chave}: dependências devem ser {sorted(DEPENDENCIAS)}")
    return erros


def validar_schema(bundle: Path, schema: Path) -> tuple[bool, str]:
    saida = subprocess.run(
        [sys.executable, "-m", "check_jsonschema", "--schemafile", str(schema), str(bundle)],
        capture_output=True, text=True, encoding="utf-8")
    return saida.returncode == 0, (saida.stdout + saida.stderr).strip()


def schema_do_cli(destino: Path) -> Path:
    cli = shutil.which("databricks")
    if not cli:
        raise PreCondicao("CLI do Databricks ausente (o schema vem de `databricks bundle schema`)")
    saida = subprocess.run([cli, "bundle", "schema"], capture_output=True, text=True,
                           encoding="utf-8")
    if saida.returncode != 0 or not saida.stdout.strip():
        raise PreCondicao(f"`databricks bundle schema` falhou: {saida.stderr.strip()[:300]}")
    destino.write_text(saida.stdout, encoding="utf-8")
    return destino


def conferir(bundle: Path = BUNDLE, schema: Path | None = None) -> int:
    conteudo = yaml.safe_load(bundle.read_text(encoding="utf-8"))
    with tempfile.TemporaryDirectory(prefix="bundle-") as pasta:
        schema = schema or schema_do_cli(Path(pasta) / "schema.json")
        valido, mensagem = validar_schema(bundle, schema)
    erros = conferir_regras(conteudo)
    if not valido:
        log.erro("bundle_fora_do_schema", mensagem[-2000:])
    for erro in erros:
        log.erro("bundle_regra_violada", erro)
    if valido and not erros:
        log.info("bundle_valido", str(bundle.relative_to(RAIZ)), jobs=sorted(JOBS))
        return 0
    return 1


PYPROJECT = """[build-system]
requires = ["hatchling>=1.25"]
build-backend = "hatchling.build"

[project]
name = "{pacote}"
version = "{versao}"
requires-python = ">=3.12"
dependencies = []

[project.scripts]
creditpulse-carga = "analitico.jobs.carga:main"
creditpulse-treino = "analitico.jobs.treino:main"

[tool.hatch.build.targets.wheel]
packages = ["analitico"]
"""


def _arquivos_do_pacote() -> list[Path]:
    origem = RAIZ / "analitico"
    return sorted(p for p in origem.rglob("*.py")
                  if "tests" not in p.relative_to(origem).parts and "__pycache__" not in p.parts)


def empacotar(destino: Path = DIST) -> Path:
    """O wheel do pacote, com versão pelo conteúdo: um wheel novo a cada mudança."""
    arquivos = _arquivos_do_pacote()
    resumo = hashlib.sha256()
    for arquivo in [*arquivos, CONFIG]:
        resumo.update(arquivo.relative_to(RAIZ).as_posix().encode())
        resumo.update(arquivo.read_bytes())
    versao = f"{VERSAO_BASE}+{resumo.hexdigest()[:10]}"
    with tempfile.TemporaryDirectory(prefix="wheel-") as temporario:
        pasta = Path(temporario)
        for arquivo in arquivos:
            alvo = pasta / arquivo.relative_to(RAIZ)
            alvo.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(arquivo, alvo)
        shutil.copy2(CONFIG, pasta / "analitico" / "carga.toml")
        (pasta / "pyproject.toml").write_text(PYPROJECT.format(pacote=PACOTE, versao=versao),
                                              encoding="utf-8")
        shutil.rmtree(destino, ignore_errors=True)
        destino.mkdir(parents=True)
        subprocess.run(["uv", "build", "--wheel", "--out-dir", str(destino), str(pasta)],
                       check=True, capture_output=True)
    [wheel] = destino.glob("*.whl")
    log.info("wheel_montado", wheel.name, arquivos=len(arquivos))
    return wheel


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m analitico.bundle")
    modo = parser.add_mutually_exclusive_group(required=True)
    modo.add_argument("--conferir", action="store_true")
    modo.add_argument("--empacotar", action="store_true")
    parser.add_argument("--schema", type=Path)
    args = parser.parse_args(argv)
    try:
        if args.empacotar:
            empacotar()
            return 0
        return conferir(schema=args.schema)
    except PreCondicao as erro:
        log.erro("pre_condicao", str(erro))
        return 2


if __name__ == "__main__":
    sys.exit(main())
