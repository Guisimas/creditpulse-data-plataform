"""Checagem de fim de fase (FR-013, SC-008, SC-010).

Falha se sobrar: recurso no resource group, regra ampla de firewall, janela aberta ou acima de
60 min, app `creditpulse-spike` no Entra ID, secret scope `spike`, notebooks da fase no
workspace ou valor no `.env`. Ao passar, registra `removido_em` dos recursos inventariados.
"""

from __future__ import annotations

import argparse
import sys

from spikes import janelas, recursos
from spikes.config import APP_NOME, ENV, RESOURCE_GROUP, TF_DIR, agora, iso, ler_env
from spikes.ferramentas import (
    FalhaDeFerramenta,
    az_json,
    escopo_existe,
    pasta_remota_existe,
    rodar,
)
from spikes.log import Log

log = Log()


def conferir() -> list[str]:
    problemas: list[str] = []

    existe = rodar(["az", "group", "exists", "-n", RESOURCE_GROUP]).stdout.strip() == "true"
    if existe:
        restantes = az_json("resource", "list", "-g", RESOURCE_GROUP) or []
        problemas.append(f"resource group ainda existe com {len(restantes)} recurso(s)")
        for servidor in az_json("postgres", "flexible-server", "list", "-g", RESOURCE_GROUP) or []:
            regras = (
                az_json(
                    "postgres",
                    "flexible-server",
                    "firewall-rule",
                    "list",
                    "-g",
                    RESOURCE_GROUP,
                    "--server-name",
                    servidor["name"],
                )
                or []
            )
            if any(r.get("endIpAddress") == "255.255.255.255" for r in regras):
                problemas.append("regra ampla de firewall ainda ativa")

    if list(TF_DIR.glob("terraform.tfstate*")):
        problemas.append("state local do Terraform ainda existe")

    abertas = janelas.janela_aberta()
    if abertas:
        problemas.append("janela de acesso amplo sem fechamento")
    if janelas.violacoes():
        problemas.append("janela de acesso amplo acima de 60 minutos registrada (SC-010)")

    apps = az_json("ad", "app", "list", "--display-name", APP_NOME) or []
    if apps:
        problemas.append(f"app {APP_NOME} ainda existe no Entra ID")

    if escopo_existe():
        problemas.append("secret scope `spike` ainda existe no Databricks")
    if pasta_remota_existe():
        problemas.append("notebooks da fase ainda estão no workspace do Databricks")

    if ENV.exists() and any(ler_env().values()):
        problemas.append(".env ainda tem valores")
    return problemas


def main(argv: list[str] | None = None) -> int:
    argparse.ArgumentParser(description=__doc__).parse_args(argv)
    try:
        problemas = conferir()
    except FalhaDeFerramenta as erro:
        log.erro("não foi possível conferir", detalhe=str(erro))
        return 2
    if problemas:
        for problema in problemas:
            log.erro(problema)
        return 1
    dados = recursos.carregar()
    momento = iso(agora())
    for recurso in dados["recursos"]:
        if not recurso.get("removido_em"):
            recurso["removido_em"] = momento
    recursos._salvar(dados, None)
    log.info("nada sobrou: 0 recursos, 0 regras amplas, 0 janelas abertas, credenciais removidas")
    return 0


if __name__ == "__main__":
    sys.exit(main())
