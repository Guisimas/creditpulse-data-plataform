"""Grava no Databricks o secret scope `creditpulse`, que os dois jobs leem.

Uso: `python -m analitico.segredos` (`make analitico-segredos`), na máquina do operador, depois do
`make env`. As senhas vêm do Key Vault (com o login do `az`); os identificadores, do `.env`. Nada
passa pelo repositório nem pelo log.

Chaves: `adls_conta`, `adls_tenant`, `adls_cliente`, `adls_segredo` (leitura do histórico),
`pg_host`, `pg_banco`, `pg_usuario` e `pg_senha` (escrita no `serving` com o `databricks_writer`).

Saída: 0 sucesso, 2 pré-condição (variável ausente ou workspace que não responde).
"""

from __future__ import annotations

import os
import sys
from collections.abc import Callable, Mapping
from typing import Any

from analitico.log_json import Log

ESCOPO = "creditpulse"
# chave do scope → (variável do .env | None, segredo do Key Vault | None)
CHAVES: dict[str, tuple[str | None, str | None]] = {
    "adls_conta": ("ADLS_CONTA", None),
    "adls_tenant": ("ANALITICO_TENANT_ID", None),
    "adls_cliente": ("ANALITICO_CLIENTE_ID", None),
    "adls_segredo": (None, "analitico-sp-segredo"),
    "pg_host": ("PG_HOST", None),
    "pg_banco": ("PG_BANCO_SERVING", None),
    "pg_usuario": (None, None),
    "pg_senha": (None, "pg-databricks-senha"),
}
USUARIO_PG = "databricks_writer"

log = Log()


class PreCondicao(Exception):
    pass


def ler_env() -> dict[str, str]:
    """O `.env` da raiz, com as variáveis do processo por cima."""
    from db.conexao import RAIZ

    valores: dict[str, str] = {}
    arquivo = RAIZ / ".env"
    if arquivo.exists():
        for linha in arquivo.read_text(encoding="utf-8").splitlines():
            linha = linha.strip()
            if linha and not linha.startswith("#") and "=" in linha:
                chave, valor = linha.split("=", 1)
                valores[chave.strip()] = valor.strip()
    valores.update({k: v for k, v in os.environ.items() if v})
    return valores


def workspace(valores: Mapping[str, str]) -> Any:
    """Cliente do workspace pelo `DATABRICKS_HOST`/`DATABRICKS_TOKEN` ou pelo perfil do `.env`."""
    from databricks.sdk import WorkspaceClient

    if valores.get("DATABRICKS_HOST") and valores.get("DATABRICKS_TOKEN"):
        return WorkspaceClient(host=valores["DATABRICKS_HOST"], token=valores["DATABRICKS_TOKEN"])
    if valores.get("DATABRICKS_CONFIG_PROFILE"):
        return WorkspaceClient(profile=valores["DATABRICKS_CONFIG_PROFILE"])
    raise PreCondicao("DATABRICKS_HOST e DATABRICKS_TOKEN (ou DATABRICKS_CONFIG_PROFILE) ausentes "
                      "no .env")


def montar(valores: Mapping[str, str], ler_segredo: Callable[[str, str], str]) -> dict[str, str]:
    cofre = valores.get("KEY_VAULT_URI")
    faltando = [v for v, _ in CHAVES.values() if v and not valores.get(v)]
    if not cofre:
        faltando.append("KEY_VAULT_URI")
    if faltando:
        raise PreCondicao(f"{', '.join(faltando)} ausentes: rode `make env`")
    saida = {}
    for chave, (variavel, segredo) in CHAVES.items():
        if variavel:
            saida[chave] = valores[variavel]
        elif segredo:
            saida[chave] = ler_segredo(cofre, segredo)
        else:
            saida[chave] = USUARIO_PG
    vazios = [c for c, v in saida.items() if not v]
    if vazios:
        raise PreCondicao(f"segredos vazios no Key Vault: {', '.join(vazios)}")
    return saida


def gravar(cliente: Any, segredos: Mapping[str, str]) -> list[str]:
    existentes = {s.name for s in cliente.secrets.list_scopes()}
    if ESCOPO not in existentes:
        cliente.secrets.create_scope(scope=ESCOPO)
        log.info("scope_criado", escopo=ESCOPO)
    for chave, valor in segredos.items():
        cliente.secrets.put_secret(scope=ESCOPO, key=chave, string_value=valor)
    log.info("scope_atualizado", escopo=ESCOPO, chaves=sorted(segredos))
    return sorted(segredos)


def main(argv: list[str] | None = None, cliente: Any = None,
         ler_segredo: Callable[[str, str], str] | None = None) -> int:
    valores = ler_env()
    try:
        if ler_segredo is None:
            from infra.operar import ler_segredo
        segredos = montar(valores, ler_segredo)
        cliente = cliente or workspace(valores)
        try:
            cliente.current_user.me()
        except Exception as erro:
            raise PreCondicao(f"o workspace do Databricks não respondeu: {type(erro).__name__}") \
                from erro
        gravar(cliente, segredos)
        return 0
    except PreCondicao as erro:
        log.erro("pre_condicao", str(erro))
        return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
