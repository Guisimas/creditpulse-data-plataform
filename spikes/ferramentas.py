"""Chamadas às CLIs (Terraform, Azure, Databricks) e ao Postgres, sem imprimir segredos."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile
from functools import cache
from pathlib import Path
from typing import Any

from spikes.config import CONTAINER, PASTA_NOTEBOOKS, SECRET_SCOPE, TF_DIR, ler_env


class FalhaDeFerramenta(RuntimeError):
    """Uma CLI terminou com erro."""


def _executavel(nome: str) -> str:
    caminho = shutil.which(nome)
    if not caminho:
        raise FalhaDeFerramenta(f"`{nome}` não está no PATH")
    return caminho


def rodar(
    comando: list[str],
    *,
    entrada: str | None = None,
    cwd: Path | None = None,
    env: dict[str, str] | None = None,
    verificar: bool = True,
    capturar: bool = True,
) -> subprocess.CompletedProcess[str]:
    resultado = subprocess.run(
        [_executavel(comando[0]), *comando[1:]],
        input=entrada,
        cwd=cwd,
        env={**os.environ, **(env or {})},
        text=True,
        encoding="utf-8",
        errors="replace",
        capture_output=capturar,
        check=False,
    )
    if verificar and resultado.returncode != 0:
        detalhe = (resultado.stderr or resultado.stdout or "").strip()[-1500:]
        raise FalhaDeFerramenta(f"{comando[0]} {comando[1] if len(comando) > 1 else ''}: {detalhe}")
    return resultado


# ---------------------------------------------------------------- Terraform


def variaveis_terraform(env: dict[str, str] | None = None) -> dict[str, str]:
    """Variáveis `TF_VAR_*` a partir do .env e da assinatura do `az login`."""
    valores = env if env is not None else ler_env()
    faltando = [c for c in ("IP_LOCAL", "EMAIL_ALERTA", "FIM_DA_FASE") if not valores.get(c)]
    if faltando:
        raise FalhaDeFerramenta(f"preencha no .env: {', '.join(faltando)}")
    variaveis = {
        "TF_VAR_subscription_id": assinatura(),
        "TF_VAR_ip_local": valores["IP_LOCAL"],
        "TF_VAR_email_alerta": valores["EMAIL_ALERTA"],
        "TF_VAR_fim_da_fase": valores["FIM_DA_FASE"],
    }
    if valores.get("REGIAO"):
        variaveis["TF_VAR_regiao"] = valores["REGIAO"]
    return variaveis


def terraform(
    *args: str, env: dict[str, str] | None = None, capturar: bool = False, verificar: bool = True
) -> subprocess.CompletedProcess[str]:
    return rodar(["terraform", *args], cwd=TF_DIR, env=env, capturar=capturar, verificar=verificar)


@cache
def saidas() -> dict[str, Any]:
    """Outputs do Terraform (inclusive os sensíveis), lidos sem imprimir."""
    bruto = terraform("output", "-json", capturar=True).stdout
    return {nome: item.get("value") for nome, item in json.loads(bruto or "{}").items()}


def saida(nome: str) -> Any:
    valor = saidas().get(nome)
    if valor in (None, ""):
        raise FalhaDeFerramenta(f"output `{nome}` vazio: a infraestrutura foi criada?")
    return valor


def recursos_no_state() -> list[dict[str, str]]:
    resultado = terraform("show", "-json", capturar=True, verificar=False)
    if resultado.returncode != 0 or not resultado.stdout.strip():
        return []
    dados = json.loads(resultado.stdout)
    encontrados: list[dict[str, str]] = []

    def percorrer(modulo: dict[str, Any]) -> None:
        for recurso in modulo.get("resources", []):
            if recurso.get("mode") == "managed":
                encontrados.append({"nome": recurso["address"], "tipo": recurso["type"]})
        for filho in modulo.get("child_modules", []):
            percorrer(filho)

    percorrer(dados.get("values", {}).get("root_module", {}))
    return encontrados


# ---------------------------------------------------------------- Azure


@cache
def assinatura() -> str:
    return rodar(["az", "account", "show", "--query", "id", "-o", "tsv"]).stdout.strip()


def az_json(*args: str) -> Any:
    saida_ = rodar(["az", *args, "-o", "json"]).stdout
    return json.loads(saida_ or "null")


# ---------------------------------------------------------------- Postgres


def conectar(banco: str, usuario: str | None = None, senha: str | None = None):
    """Conexão de administrador (ou do usuário informado), sempre com TLS (FR-019)."""
    import psycopg

    return psycopg.connect(
        host=saida("postgres_host"),
        port=5432,
        dbname=banco,
        user=usuario or saida("postgres_admin_usuario"),
        password=senha or saida("postgres_admin_senha"),
        sslmode="require",
        connect_timeout=15,
    )


# ---------------------------------------------------------------- Databricks


def databricks(*args: str, entrada: str | None = None, verificar: bool = True):
    return rodar(["databricks", *args], entrada=entrada, verificar=verificar)


def databricks_json(*args: str) -> Any:
    return json.loads(databricks(*args, "-o", "json").stdout or "null")


@cache
def pasta_remota() -> str:
    usuario = databricks_json("current-user", "me")["userName"]
    return f"/Users/{usuario}/{PASTA_NOTEBOOKS}"


def importar_notebook(local: Path) -> str:
    remoto = f"{pasta_remota()}/{local.stem}"
    databricks("workspace", "mkdirs", pasta_remota())
    databricks(
        "workspace",
        "import",
        remoto,
        "--file",
        str(local),
        "--format",
        "SOURCE",
        "--language",
        "PYTHON",
        "--overwrite",
    )
    return remoto


def executar_notebook(local: Path, parametros: dict[str, str], timeout: str = "30m") -> dict:
    """Importa o notebook, roda como job serverless e devolve o JSON do `dbutils.notebook.exit`."""
    remoto = importar_notebook(local)
    pedido = {
        "run_name": f"creditpulse-spike-{local.stem}",
        "tasks": [
            {
                "task_key": "verificacao",
                "notebook_task": {"notebook_path": remoto, "base_parameters": parametros},
            }
        ],
    }
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False, encoding="utf-8") as arq:
        json.dump(pedido, arq)
    try:
        execucao = databricks_json("jobs", "submit", "--json", f"@{arq.name}", "--timeout", timeout)
    finally:
        Path(arq.name).unlink(missing_ok=True)
    detalhe = databricks_json("jobs", "get-run", str(execucao["run_id"]))
    tarefa = detalhe["tasks"][0]["run_id"]
    saida_ = databricks_json("jobs", "get-run-output", str(tarefa))
    resultado = (saida_.get("notebook_output") or {}).get("result")
    if not resultado:
        erro = saida_.get("error") or detalhe.get("state", {}).get("state_message", "sem saída")
        raise FalhaDeFerramenta(f"notebook {local.stem} terminou sem resultado: {erro}")
    return json.loads(resultado)


def gravar_segredo(chave: str, valor: str) -> None:
    # Pela entrada padrão, para o valor não aparecer na linha de comando.
    databricks("secrets", "put-secret", SECRET_SCOPE, chave, entrada=str(valor))


def escopo_existe() -> bool:
    escopos = databricks_json("secrets", "list-scopes") or []
    return any(e.get("name") == SECRET_SCOPE for e in escopos)


def pasta_remota_existe() -> bool:
    return databricks("workspace", "get-status", pasta_remota(), verificar=False).returncode == 0


def url_container() -> str:
    return f"https://{saida('storage_conta')}.dfs.core.windows.net/{CONTAINER}"
