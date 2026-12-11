"""Gera o Parquet de teste da V2: 1.000 linhas determinísticas e o `esperado.json` (SC-004).

Campos (data model, Parquet de teste): `id` de 1 a 1.000, `valor` decimal(12,2) > 0 gerado com
semente fixa e `data` igual à partição `data=` do caminho.
"""

from __future__ import annotations

import argparse
import random
import sys
from datetime import date
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from spikes.config import CAMINHO_PARQUET, DADOS, gravar_json
from spikes.log import Log

SEMENTE = 20261209
LINHAS = 1000
DATA = date(2026, 12, 9)
SCHEMA = pa.schema(
    [
        ("id", pa.int32()),
        ("valor", pa.decimal128(12, 2)),
        ("data", pa.date32()),
    ]
)


def linhas(semente: int = SEMENTE) -> list[dict]:
    gerador = random.Random(semente)
    return [
        {
            "id": i,
            "valor": Decimal(gerador.randint(100, 5_000_000)) / Decimal(100),
            "data": DATA,
        }
        for i in range(1, LINHAS + 1)
    ]


def esperado(dados: list[dict]) -> dict:
    return {
        "linhas": len(dados),
        "soma_valor": str(sum(d["valor"] for d in dados)),
        "data": DATA.isoformat(),
        "caminho": CAMINHO_PARQUET,
        "semente": SEMENTE,
    }


def gerar(destino: Path = DADOS, semente: int = SEMENTE) -> Path:
    """Grava o Parquet no caminho particionado e o `esperado.json` ao lado da raiz."""
    dados = linhas(semente)
    arquivo = destino / CAMINHO_PARQUET
    arquivo.parent.mkdir(parents=True, exist_ok=True)
    tabela = pa.Table.from_pylist(dados, schema=SCHEMA)
    pq.write_table(tabela, arquivo)
    gravar_json(destino / "esperado.json", esperado(dados))
    return arquivo


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--destino", type=Path, default=DADOS)
    args = parser.parse_args(argv)
    arquivo = gerar(args.destino)
    Log().info("Parquet de teste gerado", arquivo=arquivo.as_posix(), linhas=LINHAS)
    return 0


if __name__ == "__main__":
    sys.exit(main())
