"""Cria o secret scope `spike` no Databricks com as credenciais da fase (FR-010).

Os valores vêm dos outputs do Terraform e vão pela entrada padrão da CLI; nada é impresso.
"""

from __future__ import annotations

import argparse
import sys

from spikes import recursos
from spikes.config import CAMINHO_PARQUET, SECRET_SCOPE
from spikes.ferramentas import (
    FalhaDeFerramenta,
    databricks,
    escopo_existe,
    gravar_segredo,
    saidas,
)
from spikes.log import Log

log = Log()


def segredos() -> dict[str, str]:
    dados = saidas()
    valores = {
        "storage_conta": dados.get("storage_conta"),
        "storage_container": dados.get("storage_container"),
        "parquet_caminho": CAMINHO_PARQUET,
        "sp_client_id": dados.get("sp_client_id"),
        "sp_tenant_id": dados.get("sp_tenant_id"),
        "sp_client_secret": dados.get("sp_client_secret"),
        "pg_host": dados.get("postgres_host"),
        "pg_usuario": "databricks_spike",
        "pg_senha": dados.get("databricks_spike_senha"),
    }
    return {chave: str(valor) for chave, valor in valores.items() if valor}


def main(argv: list[str] | None = None) -> int:
    argparse.ArgumentParser(description=__doc__).parse_args(argv)
    try:
        if not escopo_existe():
            databricks("secrets", "create-scope", SECRET_SCOPE)
        recursos.registrar_externo(
            f"databricks_secret_scope.{SECRET_SCOPE}", "databricks_secret_scope"
        )
        valores = segredos()
        for chave, valor in valores.items():
            gravar_segredo(chave, valor)
    except FalhaDeFerramenta as erro:
        log.erro("falha ao gravar segredos", detalhe=str(erro))
        return 2
    log.info("secret scope pronto", escopo=SECRET_SCOPE, chaves=sorted(valores))
    return 0


if __name__ == "__main__":
    sys.exit(main())
