"""Prepara os dados de teste (alvo `seed-spike`).

1. Aplica `spikes/sql/serving_spike.sql` e `spikes/sql/oltp_spike.sql` com o administrador.
2. Gera o Parquet de teste e o envia ao ADLS pelo `az login`, sem chave da conta (FR-019).
"""

from __future__ import annotations

import argparse
import sys

from psycopg import sql

from spikes import gerar_parquet
from spikes.config import CAMINHO_PARQUET, CONTAINER, SQL
from spikes.ferramentas import FalhaDeFerramenta, conectar, saida, saidas
from spikes.log import Log

log = Log()


def aplicar_sql(banco: str, arquivo: str, senha: str) -> None:
    texto = (SQL / arquivo).read_text(encoding="utf-8")
    with conectar(banco) as conexao:
        comando = sql.SQL(texto).format(senha=sql.Literal(senha)).as_string(conexao)
        conexao.execute(comando)
    log.info("SQL aplicado", banco=banco, arquivo=arquivo)


def enviar_parquet() -> None:
    from azure.identity import AzureCliCredential
    from azure.storage.filedatalake import DataLakeServiceClient

    arquivo = gerar_parquet.gerar()
    cliente = DataLakeServiceClient(
        f"https://{saida('storage_conta')}.dfs.core.windows.net",
        credential=AzureCliCredential(),
    )
    destino = cliente.get_file_system_client(CONTAINER).get_file_client(CAMINHO_PARQUET)
    destino.upload_data(arquivo.read_bytes(), overwrite=True)
    log.info("Parquet enviado ao ADLS", caminho=CAMINHO_PARQUET)


def main(argv: list[str] | None = None) -> int:
    argparse.ArgumentParser(description=__doc__).parse_args(argv)
    try:
        if saidas().get("postgres_host"):
            aplicar_sql("serving", "serving_spike.sql", saida("databricks_spike_senha"))
            aplicar_sql("oltp", "oltp_spike.sql", saida("debezium_spike_senha"))
        else:
            log.aviso("sem servidor de banco: só o Parquet será preparado")
        enviar_parquet()
    except FalhaDeFerramenta as erro:
        log.erro("seed falhou", detalhe=str(erro))
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
