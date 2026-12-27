"""Consultas de referência do `serving`, para conferir os números do painel.

Uso: python -m db.consultas over90 [--saida ARQUIVO]

`over90`: o over90 por modalidade e o total, ponderados pelo saldo (soma de `saldo_mais_90` sobre
soma de `saldo_total` das linhas de `posicao_carteira` do recorte; zero quando o saldo é zero), com
o horário da consulta e o dia simulado corrente. É a mesma definição da medida do Power BI em
`docs/metricas.md`. Lê com o papel `powerbi_reader`. Saída JSON em `stdout` e em `--saida` (um
arquivo existente nunca é sobrescrito: o novo ganha o horário no nome).
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import UTC, datetime
from decimal import ROUND_HALF_EVEN, Decimal
from pathlib import Path
from typing import Any

import psycopg

from db.log_json import Log

log = Log()
CASAS = Decimal("0.000001")


def razao(parte: Decimal, total: Decimal) -> Decimal:
    if not total:
        return Decimal("0").quantize(CASAS)
    return (Decimal(parte) / Decimal(total)).quantize(CASAS, rounding=ROUND_HALF_EVEN)


def _linha(nome: str, valor: str, saldo_total: Decimal, saldo_mais_90: Decimal) -> dict:
    over90 = razao(saldo_mais_90, saldo_total)
    return {nome: valor, "saldo_total": str(saldo_total), "saldo_mais_90": str(saldo_mais_90),
            "over90": str(over90), "over90_pct": f"{over90 * 100:.2f}"}


def over90(conn: psycopg.Connection) -> dict[str, Any]:
    linhas = conn.execute(
        "SELECT modalidade, sum(saldo_total), sum(saldo_mais_90) FROM serving.posicao_carteira "
        "GROUP BY modalidade ORDER BY modalidade"
    ).fetchall()
    (dia,) = conn.execute("SELECT max(data_referencia) FROM serving.posicao_contrato").fetchone()
    total = sum((x[1] for x in linhas), Decimal("0"))
    mais_90 = sum((x[2] for x in linhas), Decimal("0"))
    return {
        "consultado_em": datetime.now(UTC).isoformat(timespec="seconds"),
        "dia_simulado": dia.isoformat() if dia else None,
        "por_modalidade": [_linha("modalidade", m, t, s) for m, t, s in linhas],
        "total": _linha("recorte", "total", total, mais_90),
    }


def caminho_livre(caminho: Path, agora: datetime | None = None) -> Path:
    if not caminho.exists():
        return caminho
    marca = (agora or datetime.now(UTC)).strftime("%Y%m%dT%H%M%S")
    return caminho.with_name(f"{caminho.stem}-{marca}{caminho.suffix}")


CONSULTAS = {"over90": over90}


def main(argv: list[str] | None = None) -> int:
    from db.conexao import PreCondicao, dsn_powerbi

    parser = argparse.ArgumentParser(prog="python -m db.consultas")
    parser.add_argument("consulta", choices=sorted(CONSULTAS))
    parser.add_argument("--saida", type=Path)
    args = parser.parse_args(argv)
    try:
        dsn = dsn_powerbi()
    except PreCondicao as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    try:
        with psycopg.connect(dsn) as conn:
            conn.read_only = True
            resultado = CONSULTAS[args.consulta](conn)
    except psycopg.Error as erro:
        log.erro("falha", f"{type(erro).__name__}: {erro}"[:300])
        return 1
    texto = json.dumps(resultado, ensure_ascii=False, indent=2)
    print(texto)
    if args.saida:
        destino = caminho_livre(args.saida)
        destino.parent.mkdir(parents=True, exist_ok=True)
        destino.write_text(texto + "\n", encoding="utf-8")
        log.info("consulta_gravada", consulta=args.consulta, saida=str(destino))
    return 0


if __name__ == "__main__":
    sys.exit(main())
