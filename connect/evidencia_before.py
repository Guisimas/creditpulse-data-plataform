"""Evidência do SC-003: alterações de `contrato` e `parcela` trazem o `before` completo.

Uso: python -m connect.evidencia_before [--amostra 200] [--saida ARQUIVO]

Lê as alterações (`op=u`) de `cdc.core.contrato` e `cdc.core.parcela`; para cada uma, confere que
toda coluna NOT NULL da tabela está preenchida no `before`. Numa amostra (`--amostra` por tabela),
confere também que o `after` da última alteração de cada chave é igual à linha atual do banco
(com o simulador parado). Relatório JSON; saída 0 só com 100% completo e 0 divergências.
"""

from __future__ import annotations

import argparse
import json
import sys
from decimal import Decimal
from pathlib import Path
from typing import Any

import psycopg

from connect.log_json import Log
from connect.reconciliar import ler_topicos

TABELAS = {"contrato": "contrato_id", "parcela": "parcela_id"}
log = Log("connect")


def colunas_obrigatorias(dsn: str, tabela: str) -> list[str]:
    with psycopg.connect(dsn, autocommit=True) as conn:
        return [c for (c,) in conn.execute(
            "SELECT column_name FROM information_schema.columns WHERE table_schema = 'core' "
            "AND table_name = %s AND is_nullable = 'NO' ORDER BY ordinal_position", (tabela,))]


def avaliar(alteracoes: list[dict[str, Any]], obrigatorias: list[str]) -> dict[str, int]:
    completas = sum(
        1 for a in alteracoes
        if a.get("before") and all(a["before"].get(c) is not None for c in obrigatorias)
    )
    return {"alteracoes": len(alteracoes), "before_completo": completas}


def _normalizar(valor: Any) -> Any:
    return str(valor) if isinstance(valor, Decimal) else valor


def conferir_amostra(dsn: str, tabela: str, ultimos: dict[Any, dict[str, Any]],
                     amostra: int) -> int:
    chave = TABELAS[tabela]
    divergentes = 0
    escolhidas = list(ultimos.items())[:amostra]
    with psycopg.connect(dsn, autocommit=True) as conn:
        for id_, depois in escolhidas:
            linha = conn.execute(
                f"SELECT valor_pago, status FROM core.{tabela} WHERE {chave} = %s"
                if tabela == "parcela" else
                f"SELECT saldo_devedor, status FROM core.{tabela} WHERE {chave} = %s",
                (id_,),
            ).fetchone()
            campos = ("valor_pago", "status") if tabela == "parcela" else ("saldo_devedor",
                                                                           "status")
            esperado = tuple(_normalizar(depois.get(c)) for c in campos)
            if linha is None or tuple(_normalizar(v) for v in linha) != esperado:
                divergentes += 1
    return divergentes


def main(argv: list[str] | None = None) -> int:
    from db.conexao import PreCondicao, dsn_debezium

    parser = argparse.ArgumentParser(prog="python -m connect.evidencia_before")
    parser.add_argument("--amostra", type=int, default=200)
    parser.add_argument("--saida", type=Path)
    args = parser.parse_args(argv)
    try:
        dsn = dsn_debezium()
    except PreCondicao as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    resultado: dict[str, Any] = {"tabelas": {}}
    for tabela, chave in TABELAS.items():
        alteracoes: list[dict[str, Any]] = []
        ultimos: dict[Any, dict[str, Any]] = {}
        for _, _, valor in ler_topicos([f"cdc.core.{tabela}"]):
            if valor and valor.get("op") == "u":
                alteracoes.append(valor)
                ultimos[valor["after"][chave]] = valor["after"]
        avaliado = avaliar(alteracoes, colunas_obrigatorias(dsn, tabela))
        avaliado["divergentes_na_amostra"] = conferir_amostra(dsn, tabela, ultimos, args.amostra)
        avaliado["amostra"] = min(args.amostra, len(ultimos))
        resultado["tabelas"][tabela] = avaliado
    resultado["ok"] = all(
        t["alteracoes"] > 0 and t["before_completo"] == t["alteracoes"]
        and t["divergentes_na_amostra"] == 0
        for t in resultado["tabelas"].values()
    )
    texto = json.dumps(resultado, indent=2, ensure_ascii=False)
    print(texto)
    if args.saida:
        args.saida.parent.mkdir(parents=True, exist_ok=True)
        args.saida.write_text(texto + "\n", encoding="utf-8")
    return 0 if resultado["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
