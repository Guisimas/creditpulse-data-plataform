"""Retrato e comparação das tabelas do `serving` que os jobs gravam.

Uso:
    python -m flink.comparar retrato --saida ARQUIVO
    python -m flink.comparar comparar --a ARQUIVO --b ARQUIVO [--saida ARQUIVO]

O retrato guarda todas as linhas das tabelas numa única transação de leitura. A comparação diz, por
tabela, quantas linhas há de cada lado, só em A, só em B e com valor diferente. Ficam fora só os
horários de gravação e as colunas de envio dos alertas, que mudam a cada reprocessamento sem mudar
o resultado (`TABELAS`).

O retrato é arquivo de trabalho, com os dados do `serving`: não vai para as evidências. O resultado
da comparação pode ir, porque os exemplos trazem só a chave da linha.

Saída: 0 iguais (ou retrato gravado), 1 diferentes, 2 pré-condição.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from flink.log_json import Log

VERSAO = 1
MAX_EXEMPLOS = 20

log = Log("flink")


@dataclass(frozen=True)
class Tabela:
    chave: tuple[str, ...]
    fora: frozenset[str]


# Nenhuma outra coluna sai da comparação sem registro em ADR.
TABELAS: dict[str, Tabela] = {
    "posicao_contrato": Tabela(("contrato_id",), frozenset({"atualizado_em"})),
    "posicao_carteira": Tabela(("modalidade", "uf"), frozenset({"atualizado_em"})),
    "cliente_features": Tabela(("cliente_id",), frozenset({"atualizado_em"})),
    "transicao_faixa": Tabela(("evento_id",), frozenset({"processado_em", "gravado_em"})),
    "alerta": Tabela(("alerta_id",), frozenset({
        "gravado_em", "status_envio", "enviado_em", "mensagem_id", "resumo_id", "reservado_em",
        "tentativas", "motivo"})),
}


class RetratoInvalido(Exception):
    pass


def retrato(dsn: str) -> dict[str, Any]:
    """Todas as linhas comparáveis, com os valores em texto, num instante só do banco."""
    import psycopg
    from psycopg import sql

    tabelas: dict[str, Any] = {}
    with psycopg.connect(dsn) as conn:
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        conn.execute("SET LOCAL TIME ZONE 'UTC'")
        for nome, tabela in TABELAS.items():
            existentes = [c for (c,) in conn.execute(
                "SELECT column_name::TEXT FROM information_schema.columns "
                "WHERE table_schema = 'serving' AND table_name = %s ORDER BY ordinal_position",
                (nome,))]
            if not existentes:
                raise RetratoInvalido(f"serving.{nome} não existe: rode `make migrate`")
            colunas = [c for c in existentes if c not in tabela.fora]
            consulta = sql.SQL("SELECT {} FROM serving.{} ORDER BY {}").format(
                sql.SQL(", ").join(sql.SQL("{}::TEXT").format(sql.Identifier(c))
                                   for c in colunas),
                sql.Identifier(nome),
                sql.SQL(", ").join(map(sql.Identifier, tabela.chave)))
            tabelas[nome] = {"colunas": colunas,
                             "linhas": [list(linha) for linha in conn.execute(consulta)]}
    return {"versao": VERSAO, "gerado_em": datetime.now(UTC).isoformat(timespec="milliseconds"),
            "tabelas": tabelas}


def _por_chave(nome: str, dados: Mapping[str, Any]) -> dict[tuple, dict[str, str | None]]:
    chave = TABELAS[nome].chave
    linhas: dict[tuple, dict[str, str | None]] = {}
    for valores in dados["linhas"]:
        linha = dict(zip(dados["colunas"], valores, strict=True))
        k = tuple(linha[c] for c in chave)
        if k in linhas:
            raise RetratoInvalido(f"{nome}: chave repetida no retrato")
        linhas[k] = linha
    return linhas


def comparar_tabela(nome: str, a: Mapping[str, Any], b: Mapping[str, Any]) -> dict[str, Any]:
    if a["colunas"] != b["colunas"]:
        raise RetratoInvalido(f"{nome}: os retratos têm colunas diferentes")
    em_a, em_b = _por_chave(nome, a), _por_chave(nome, b)
    so_a, so_b = sorted(em_a.keys() - em_b.keys()), sorted(em_b.keys() - em_a.keys())
    diferentes, colunas = [], Counter()
    for k in sorted(em_a.keys() & em_b.keys()):
        mudou = [c for c in a["colunas"] if em_a[k][c] != em_b[k][c]]
        if mudou:
            diferentes.append(k)
            colunas.update(mudou)
    casos = [("so_em_a", k) for k in so_a] + [("so_em_b", k) for k in so_b] + \
        [("diferente", k) for k in diferentes]
    chave = TABELAS[nome].chave
    return {
        "linhas_a": len(em_a), "linhas_b": len(em_b), "so_em_a": len(so_a), "so_em_b": len(so_b),
        "diferentes": len(diferentes), "colunas_diferentes": dict(colunas),
        "exemplos": [{"caso": caso, **dict(zip(chave, k, strict=True))}
                     for caso, k in casos[:MAX_EXEMPLOS]],
        "ok": not casos,
    }


def comparar(a: Mapping[str, Any], b: Mapping[str, Any]) -> dict[str, Any]:
    for lado, dados in (("A", a), ("B", b)):
        if dados.get("versao") != VERSAO or set(dados.get("tabelas", {})) != set(TABELAS):
            raise RetratoInvalido(f"o retrato {lado} não é do formato atual")
    tabelas = {n: comparar_tabela(n, a["tabelas"][n], b["tabelas"][n]) for n in TABELAS}
    return {"retrato_a": a["gerado_em"], "retrato_b": b["gerado_em"],
            "fora_da_comparacao": {n: sorted(t.fora) for n, t in TABELAS.items()},
            "tabelas": tabelas, "ok": all(t["ok"] for t in tabelas.values())}


def _ler(caminho: Path) -> dict[str, Any]:
    try:
        return json.loads(caminho.read_text(encoding="utf-8"))
    except (OSError, ValueError) as erro:
        raise RetratoInvalido(f"não consegui ler {caminho}: {type(erro).__name__}") from None


def _gravar(caminho: Path, texto: str) -> None:
    caminho.parent.mkdir(parents=True, exist_ok=True)
    caminho.write_text(texto + "\n", encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    import psycopg

    from db.conexao import PreCondicao, dsn_admin_serving

    parser = argparse.ArgumentParser(prog="python -m flink.comparar")
    sub = parser.add_subparsers(dest="comando", required=True)
    p_retrato = sub.add_parser("retrato")
    p_retrato.add_argument("--saida", type=Path, required=True)
    p_comparar = sub.add_parser("comparar")
    p_comparar.add_argument("--a", type=Path, required=True)
    p_comparar.add_argument("--b", type=Path, required=True)
    p_comparar.add_argument("--saida", type=Path)
    args = parser.parse_args(argv)
    try:
        if args.saida and args.saida.exists():
            raise RetratoInvalido(f"{args.saida} já existe; escolha outro nome")
        if args.comando == "retrato":
            dados = retrato(dsn_admin_serving())
            _gravar(args.saida, json.dumps(dados, ensure_ascii=False))
            log.info("retrato_gravado", arquivo=str(args.saida),
                     linhas={n: len(t["linhas"]) for n, t in dados["tabelas"].items()})
            return 0
        resultado = comparar(_ler(args.a), _ler(args.b))
    except (PreCondicao, RetratoInvalido) as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    except psycopg.Error as erro:
        log.erro("retrato_falhou", type(erro).__name__)
        return 1
    texto = json.dumps(resultado, indent=2, ensure_ascii=False)
    if args.saida:
        _gravar(args.saida, texto)
    print(texto)
    log.info("serving_comparado", ok=resultado["ok"])
    return 0 if resultado["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
