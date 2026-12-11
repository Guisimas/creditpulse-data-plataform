"""Remove credenciais e acessos da fase (FR-013, research R10).

Revoga a exceção de privilégio, remove o slot de replicação, apaga o secret scope `spike`, os
notebooks importados no workspace do Databricks e os valores do `.env`.
"""

from __future__ import annotations

import argparse
import sys
import urllib.request

from spikes import recursos, registro
from spikes.config import SECRET_SCOPE, SQL, V3, esvaziar_env
from spikes.ferramentas import (
    FalhaDeFerramenta,
    conectar,
    databricks,
    escopo_existe,
    pasta_remota,
    pasta_remota_existe,
    saidas,
)
from spikes.log import Log

CONECTOR = "spike-cdc"
CONNECT_URL = "http://localhost:8083"
log = Log()


def remover_conector() -> None:
    """Para o Debezium antes de remover o slot; ignora se a stack local estiver desligada."""
    pedido = urllib.request.Request(f"{CONNECT_URL}/connectors/{CONECTOR}", method="DELETE")
    try:
        urllib.request.urlopen(pedido, timeout=10).close()
        log.info("conector removido do Kafka Connect")
    except OSError:
        pass


def remover_slot_e_excecao() -> None:
    try:
        if not saidas().get("postgres_host"):
            log.info("sem servidor de banco: slot e exceção já não existem")
            return
    except FalhaDeFerramenta:
        log.aviso("sem state do Terraform: slot e exceção não conferidos")
        return
    remover_conector()
    with conectar("oltp") as conexao:
        if registro.excecoes_ativas(V3):
            conexao.execute((SQL / "revogar_excecao.sql").read_text(encoding="utf-8"))
            registro.revogar_excecoes(V3)
            log.info("exceção de privilégio revogada (FR-011)")
        removidos = conexao.execute(
            "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
            "WHERE slot_name = 'spike_slot' AND NOT active"
        ).fetchall()
        log.info("slot de replicação", removido=bool(removidos))


def remover_escopo() -> None:
    if escopo_existe():
        databricks("secrets", "delete-scope", SECRET_SCOPE)
        log.info("secret scope removido", escopo=SECRET_SCOPE)
    recursos.registrar_externo(
        f"databricks_secret_scope.{SECRET_SCOPE}", "databricks_secret_scope", removido=True
    )


def remover_notebooks() -> None:
    if pasta_remota_existe():
        databricks("workspace", "delete", pasta_remota(), "--recursive")
        log.info("notebooks da fase removidos do workspace")
    recursos.registrar_externo("databricks_notebooks", "databricks_notebooks", removido=True)


def limpar_env() -> None:
    apagados = esvaziar_env()
    recursos.registrar_externo("env_local", "env_local", removido=True)
    log.info("valores do .env apagados", quantidade=apagados)


def limpar(incluir_env: bool = True) -> int:
    falhas = 0
    for passo in (remover_slot_e_excecao, remover_escopo, remover_notebooks):
        try:
            passo()
        except Exception as erro:  # cada passo é independente; o infra-check confere o resto
            falhas += 1
            log.erro(f"falha em {passo.__name__}", detalhe=str(erro))
    if incluir_env:
        limpar_env()
    return 1 if falhas else 0


def main(argv: list[str] | None = None) -> int:
    argparse.ArgumentParser(description=__doc__).parse_args(argv)
    return limpar()


if __name__ == "__main__":
    sys.exit(main())
