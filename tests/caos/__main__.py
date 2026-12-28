"""Uso: python -m tests.caos --caso 1|2|3

Códigos: 0 aprovado, 1 reprovado (com relatório), 2 pré-condição (nenhuma falha provocada).
"""

from __future__ import annotations

import argparse
import sys

from tests.caos import caso1, caso2, caso3
from tests.caos.comum import Ambiente, executar, log

ROTEIROS = {1: caso1.roteiro, 2: caso2.roteiro, 3: caso3.roteiro}


def main(argv: list[str] | None = None) -> int:
    from db.conexao import PreCondicao

    parser = argparse.ArgumentParser(prog="python -m tests.caos")
    parser.add_argument("--caso", type=int, choices=sorted(ROTEIROS), required=True)
    args = parser.parse_args(argv)
    try:
        amb = Ambiente()
    except PreCondicao as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    return executar(args.caso, ROTEIROS[args.caso], amb)


if __name__ == "__main__":
    sys.exit(main())
