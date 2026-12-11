"""Gera um SAS de delegação de usuário para o container `spike` e o grava no secret scope.

O SAS é assinado com a credencial do `az login` (Entra ID), nunca com a chave da conta; só
`read` + `list`, restrito ao container (FR-016). A chave de delegação do Azure vale no máximo
7 dias, então a validade é o menor entre o fim da fase e 7 dias; rode de novo se expirar.
"""

from __future__ import annotations

import argparse
import sys
from datetime import timedelta

from spikes.config import CONTAINER, agora, ler_env, ler_iso
from spikes.ferramentas import FalhaDeFerramenta, gravar_segredo, saida
from spikes.log import Log

MAXIMO = timedelta(days=7) - timedelta(minutes=5)


def main(argv: list[str] | None = None) -> int:
    argparse.ArgumentParser(description=__doc__).parse_args(argv)
    from azure.identity import AzureCliCredential
    from azure.storage.filedatalake import (
        DataLakeServiceClient,
        FileSystemSasPermissions,
        generate_file_system_sas,
    )

    log = Log()
    fim_da_fase = ler_env().get("FIM_DA_FASE")
    if not fim_da_fase:
        log.erro("preencha FIM_DA_FASE no .env")
        return 2
    inicio = agora() - timedelta(minutes=5)
    validade = min(ler_iso(fim_da_fase), agora() + MAXIMO)
    try:
        conta = saida("storage_conta")
        cliente = DataLakeServiceClient(
            f"https://{conta}.dfs.core.windows.net", credential=AzureCliCredential()
        )
        chave = cliente.get_user_delegation_key(inicio, validade)
        token = generate_file_system_sas(
            conta,
            CONTAINER,
            credential=chave,
            permission=FileSystemSasPermissions(read=True, list=True),
            expiry=validade,
            start=inicio,
            protocol="https",
        )
        gravar_segredo("sas_token", token)
    except FalhaDeFerramenta as erro:
        log.erro("falha ao gerar o SAS", detalhe=str(erro))
        return 2
    log.info("SAS de delegação de usuário gravado no secret scope", validade=validade.isoformat())
    return 0


if __name__ == "__main__":
    sys.exit(main())
