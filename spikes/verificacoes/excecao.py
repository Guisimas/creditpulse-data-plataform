"""Exceção de privilégio da V3 (FR-011): concede `azure_pg_admin` ao usuário do Debezium.

Só pode ser usada depois de uma falha da V3 com privilégio mínimo. O erro original dessa falha
e a permissão concedida vão para `excecoes` no registro da V3; a revogação é feita pelo
`make spike-limpar-credenciais` antes da remoção da infraestrutura.
"""

from __future__ import annotations

import argparse
import sys

from spikes import registro
from spikes.config import SQL, V3
from spikes.ferramentas import FalhaDeFerramenta, conectar
from spikes.log import Log


def main(argv: list[str] | None = None) -> int:
    argparse.ArgumentParser(description=__doc__).parse_args(argv)
    log = Log(V3)
    falhas = [
        e
        for e in registro.carregar(V3)["execucoes"]
        if not e["sucesso"] and not e.get("descartada")
    ]
    if not falhas:
        log.erro("nenhuma falha da V3 registrada: a exceção só vale depois da falha com o mínimo")
        return 2
    if registro.excecoes_ativas(V3):
        log.aviso("exceção já concedida e não revogada")
        return 0
    try:
        with conectar("oltp") as conexao:
            conexao.execute((SQL / "excecao_privilegio.sql").read_text(encoding="utf-8"))
    except FalhaDeFerramenta as erro:
        log.erro("erro de configuração", detalhe=str(erro))
        return 2
    registro.registrar_excecao(V3, "azure_pg_admin", falhas[-1]["erro"])
    log.info("exceção concedida e registrada; rode a V3 de novo duas vezes")
    return 0


if __name__ == "__main__":
    sys.exit(main())
