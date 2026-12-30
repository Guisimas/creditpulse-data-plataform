"""O CI roda a suíte inteira do Python, com cada teste em `unitarios` ou em `integracao`."""

from __future__ import annotations

import ast
import re
import shlex
import subprocess
import sys
import tomllib
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
import yaml

RAIZ = Path(__file__).resolve().parents[2]
CI = yaml.safe_load((RAIZ / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8"))
JOBS = ("unitarios", "integracao")
PARTES = {p["parte"]: p["testes"].split()
          for p in CI["jobs"]["integracao"]["strategy"]["matrix"]["include"]}
SOBE_CONTEINER = re.compile(r"Container$|^(DockerImage|DockerCompose|Network)$")


def _argumentos_do_pytest(job: str) -> list[str]:
    comandos = [shlex.split(passo["run"]) for passo in CI["jobs"][job]["steps"]
                if "pytest" in passo.get("run", "")]
    assert len(comandos) == 1, f"{job}: esperava um comando do pytest"
    assert comandos[0][:3] == ["uv", "run", "pytest"]
    return comandos[0][3:]


def _coletar(args: list[str]) -> list[str]:
    saida = subprocess.run(
        [sys.executable, "-m", "pytest", "--collect-only", "-q", "-p", "no:cacheprovider", *args],
        cwd=RAIZ, capture_output=True, text=True, encoding="utf-8", timeout=300)
    assert saida.returncode == 0, saida.stdout[-2000:] + saida.stderr[-2000:]
    return [linha for linha in saida.stdout.splitlines() if "::" in linha]


@pytest.fixture(scope="module")
def colecoes() -> dict[str, list[str]]:
    pedidos = {"todos": [], "unitarios": ["-m", "not integracao"],
               "integracao": ["-m", "integracao"],
               **{f"parte:{p}": ["-m", "integracao", *testes] for p, testes in PARTES.items()}}
    with ThreadPoolExecutor(len(pedidos)) as grupo:
        return dict(zip(pedidos, grupo.map(_coletar, pedidos.values()), strict=True))


def test_cada_teste_cai_em_exatamente_um_job(colecoes):
    unitarios, integracao = set(colecoes["unitarios"]), set(colecoes["integracao"])
    assert unitarios and integracao
    assert not unitarios & integracao
    assert unitarios | integracao == set(colecoes["todos"])
    assert len(colecoes["unitarios"]) + len(colecoes["integracao"]) == len(colecoes["todos"])


def test_cada_teste_de_integracao_cai_em_exatamente_uma_parte(colecoes):
    partes = [teste for p in PARTES for teste in colecoes[f"parte:{p}"]]
    assert sorted(partes) == sorted(colecoes["integracao"])


def test_os_jobs_so_selecionam_pelo_marcador():
    # `--ignore`, `-k` ou `--deselect` esconderiam testes sem ninguém perceber.
    assert _argumentos_do_pytest("unitarios") == ["-m", "not integracao"]
    assert _argumentos_do_pytest("integracao") == ["-m", "integracao", "${{", "matrix.testes",
                                                   "}}"]
    assert not [a for testes in PARTES.values() for a in testes if a.startswith("-")]
    for job in (*JOBS, "java"):
        assert not CI["jobs"][job].get("continue-on-error")
        assert not any(p.get("continue-on-error") for p in CI["jobs"][job]["steps"])


def _funcoes_que_sobem_conteiner(caminho: Path) -> set[str]:
    nomes = set()
    for no in ast.walk(ast.parse(caminho.read_text(encoding="utf-8"))):
        if not isinstance(no, ast.FunctionDef | ast.AsyncFunctionDef):
            continue
        for chamada in ast.walk(no):
            if isinstance(chamada, ast.Call):
                alvo = chamada.func
                nome = getattr(alvo, "id", getattr(alvo, "attr", ""))
                if SOBE_CONTEINER.search(nome):
                    nomes.add(no.name)
    return nomes


def test_toda_fixture_que_sobe_conteiner_esta_na_lista(pytestconfig):
    """Um teste novo com contêiner fora da lista cairia no job `unitarios`."""
    raiz = pytestconfig.pluginmanager.getplugin(str(RAIZ / "conftest.py"))
    pyproject = tomllib.loads((RAIZ / "pyproject.toml").read_text(encoding="utf-8"))
    achadas = set()
    for pasta in pyproject["tool"]["pytest"]["ini_options"]["testpaths"]:
        for arquivo in (RAIZ / pasta).rglob("*.py"):
            achadas |= _funcoes_que_sobem_conteiner(arquivo)
    assert achadas == raiz.FIXTURES_COM_CONTEINER


def test_lint_cobre_o_python_e_todo_o_terraform():
    comandos = [p["run"] for p in CI["jobs"]["lint"]["steps"] if "run" in p]
    assert "uv run ruff check ." in comandos
    formatadas = {c.split()[-1] for c in comandos
                  if c.startswith("terraform fmt -check -recursive")}
    for raiz in CI["jobs"]["terraform"]["strategy"]["matrix"]["raiz"]:
        assert any(raiz.startswith(pasta) for pasta in formatadas), raiz


def test_so_o_plano_pode_pedir_o_token_da_nuvem():
    assert CI["permissions"] == {"contents": "read"}
    for nome, job in CI["jobs"].items():
        if nome != "plano":
            assert "permissions" not in job, nome


def test_java_roda_a_suite_completa():
    [comando] = [p for p in CI["jobs"]["java"]["steps"] if "run" in p]
    assert comando["run"] == "mvn -B verify" and comando["working-directory"] == "flink"


def test_plano_so_roda_neste_repositorio_e_com_actions_fixadas():
    plano = CI["jobs"]["plano"]
    assert plano["permissions"] == {"contents": "read", "id-token": "write"}
    assert "head.repo.full_name == github.repository" in plano["if"]
    assert "refs/heads/main" in plano["if"]
    actions = [p["uses"] for p in plano["steps"] if "uses" in p]
    assert actions and all(re.search(r"@[0-9a-f]{40}$", a) for a in actions)
    assert not any("upload-artifact" in a for a in actions)
    assert not plano.get("continue-on-error")


def test_bundle_do_databricks_validado_sem_segredo():
    """O CI valida o bundle contra o schema (sem login) e nunca recebe token do Databricks."""
    passos = CI["jobs"]["unitarios"]["steps"]
    assert "uv run python -m analitico.bundle --conferir" in [p.get("run") for p in passos]
    assert any(p.get("uses", "").startswith("databricks/setup-cli") for p in passos)
    texto = (RAIZ / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert "DATABRICKS_TOKEN" not in texto and "DATABRICKS_HOST" not in texto
    assert "bundle deploy" not in texto


@pytest.mark.parametrize("job", ["unitarios", "integracao"])
def test_job_tem_java_17_para_o_pyspark(job):
    # O PySpark 4 não sobe no Java padrão do runner ("getSubject is not supported").
    java = [p for p in CI["jobs"][job]["steps"]
            if p.get("uses", "").startswith("actions/setup-java")]
    assert java and java[0]["with"]["java-version"] == "17"
