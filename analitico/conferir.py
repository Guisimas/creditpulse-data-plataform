"""Conferências do caminho analítico, da máquina do operador.

Uso: `python -m analitico.conferir <subcomando>`:
- `safra [--safras N] [--semente S] [--saida F]`: sorteia N safras com pelo menos 6 MOBs no
  `serving` e recalcula o over90 e a quantidade de contratos por SQL direto no OLTP, com a mesma
  definição de atraso (uma parcela vencida há mais de 90 dias e não paga até o fim do MOB); tudo
  precisa bater a 4 casas;
- `roll-rate [--saida F]`: a soma dos percentuais de cada origem, mês e modalidade é 100,0000;
- `pd [--saida F]`: todo `versao_modelo` do `serving.pd_contrato` é uma versão registrada no Unity
  Catalog;
- `retrato --saida F`: todas as colunas das três tabelas diárias, horários incluídos (arquivo de
  trabalho com os dados: não é evidência);
- `comparar --a F1 --b F2 [--saida F]`: dois retratos são idênticos.

Os relatórios não trazem CPF nem nome e nunca sobrescrevem um arquivo existente.
Saída: 0 confere, 1 diverge, 2 pré-condição (sem conexão, arquivo já existe).
"""

from __future__ import annotations

import argparse
import json
import random
import sys
from collections.abc import Iterable
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

from analitico.calendario import fim_do_mes, somar_meses
from analitico.escoragem import NOME_MODELO, versao_modelo
from analitico.log_json import Log
from analitico.serving import TABELAS_DIARIAS

MIN_MOBS = 6
_CASAS = Decimal("0.0001")

log = Log()


class PreCondicao(Exception):
    pass


def fim_do_mob(safra: str, mob: int) -> date:
    return fim_do_mes(somar_meses(date(int(safra[:4]), int(safra[5:]), 1), mob))


SQL_OVER90_OLTP = """
WITH base AS (
    SELECT c.contrato_id, c.valor_principal
    FROM core.contrato AS c JOIN core.produto AS p USING (produto_id)
    WHERE to_char(c.data_contratacao, 'YYYY-MM') = %(safra)s AND p.modalidade = %(modalidade)s
      AND c.data_contratacao <= %(fim)s
)
SELECT count(*),
       round(100.0 * coalesce(sum(b.valor_principal) FILTER (WHERE EXISTS (
           SELECT 1 FROM core.parcela AS x
           WHERE x.contrato_id = b.contrato_id
             AND x.data_vencimento + 91 <= %(fim)s
             AND (x.data_pagamento IS NULL OR x.data_pagamento > x.data_vencimento + 91))), 0)
             / nullif(sum(b.valor_principal), 0), 4)
FROM base AS b
"""


def sortear_safras(serving: Any, quantidade: int, semente: int | None) -> list[tuple[str, str]]:
    candidatas = [tuple(r) for r in serving.execute(
        "SELECT safra, modalidade FROM serving.safra_mensal GROUP BY safra, modalidade "
        "HAVING count(*) >= %s ORDER BY safra, modalidade", (MIN_MOBS,)).fetchall()]
    sorteio = random.Random(semente)
    return sorted(sorteio.sample(candidatas, min(quantidade, len(candidatas))))


def conferir_safra(serving: Any, oltp: Any, quantidade: int,
                   semente: int | None) -> dict[str, Any]:
    escolhidas = sortear_safras(serving, quantidade, semente)
    linhas = []
    for safra, modalidade in escolhidas:
        for mob, qtd, over90 in serving.execute(
                "SELECT mob, qtd_contratos, over90_pct FROM serving.safra_mensal "
                "WHERE safra = %s AND modalidade = %s ORDER BY mob", (safra, modalidade)):
            fim = fim_do_mob(safra, mob)
            qtd_oltp, over90_oltp = oltp.execute(
                SQL_OVER90_OLTP, {"safra": safra, "modalidade": modalidade, "fim": fim}).fetchone()
            confere = qtd == qtd_oltp and over90_oltp is not None and (
                Decimal(over90).quantize(_CASAS) == Decimal(over90_oltp).quantize(_CASAS))
            linhas.append({"safra": safra, "modalidade": modalidade, "mob": mob,
                           "fim_mob": fim.isoformat(), "qtd_serving": qtd, "qtd_oltp": qtd_oltp,
                           "over90_serving": str(over90), "over90_oltp": str(over90_oltp),
                           "confere": confere})
    return {"conferencia": "safra", "semente": semente, "safras": [list(s) for s in escolhidas],
            "linhas": linhas,
            "confere": bool(linhas) and all(linha["confere"] for linha in linhas)}


def conferir_roll_rate(serving: Any) -> dict[str, Any]:
    grupos = serving.execute(
        "SELECT mes_referencia, modalidade, faixa_origem, sum(pct) FROM serving.roll_rate_mensal "
        "GROUP BY 1, 2, 3 ORDER BY 1, 2, 3").fetchall()
    divergentes = [{"mes_referencia": m, "modalidade": mod, "faixa_origem": o, "soma": str(s)}
                   for m, mod, o, s in grupos if Decimal(s) != Decimal("100.0000")]
    return {"conferencia": "roll_rate", "grupos": len(grupos), "divergentes": divergentes,
            "confere": bool(grupos) and not divergentes}


def versoes_registradas(cliente: Any, nome: str = NOME_MODELO) -> set[str]:
    return {versao_modelo(nome, v.version)
            for v in cliente.model_versions.list(full_name=nome)}


def conferir_pd(serving: Any, cliente: Any) -> dict[str, Any]:
    usadas = {v for (v,) in serving.execute(
        "SELECT DISTINCT versao_modelo FROM serving.pd_contrato ORDER BY 1").fetchall()}
    registradas = versoes_registradas(cliente)
    ausentes = sorted(usadas - registradas)
    return {"conferencia": "pd", "usadas": sorted(usadas), "registradas": sorted(registradas),
            "ausentes": ausentes, "confere": bool(usadas) and not ausentes}


def retrato(serving: Any) -> dict[str, list[list[Any]]]:
    saida = {}
    for nome, tabela in TABELAS_DIARIAS.items():
        colunas = ", ".join((*tabela.colunas,))
        ordem = ", ".join(tabela.chave)
        linhas = serving.execute(
            f"SELECT {colunas} FROM serving.{nome} ORDER BY {ordem}").fetchall()
        saida[nome] = [[_texto(v) for v in linha] for linha in linhas]
    return saida


def _texto(valor: Any) -> Any:
    return valor if valor is None or isinstance(valor, (int, str)) else str(valor)


def comparar(a: dict[str, list], b: dict[str, list]) -> dict[str, Any]:
    tabelas = {}
    for nome, tabela in TABELAS_DIARIAS.items():
        n = len(tabela.chave)
        linhas_a = {tuple(r[:n]): r for r in a.get(nome, [])}
        linhas_b = {tuple(r[:n]): r for r in b.get(nome, [])}
        tabelas[nome] = {
            "linhas_a": len(linhas_a), "linhas_b": len(linhas_b),
            "so_em_a": len(linhas_a.keys() - linhas_b.keys()),
            "so_em_b": len(linhas_b.keys() - linhas_a.keys()),
            "diferentes": sum(1 for k in linhas_a.keys() & linhas_b.keys()
                              if linhas_a[k] != linhas_b[k]),
        }
    confere = all(t["so_em_a"] == t["so_em_b"] == t["diferentes"] == 0
                  for t in tabelas.values())
    return {"conferencia": "comparar", "tabelas": tabelas, "confere": confere}


def gravar(relatorio: Any, saida: Path | None) -> None:
    if saida is None:
        return
    if saida.exists():
        raise PreCondicao(f"{saida} já existe: escolha outro nome (nada é sobrescrito)")
    saida.parent.mkdir(parents=True, exist_ok=True)
    saida.write_text(json.dumps(relatorio, ensure_ascii=False, indent=2, default=str) + "\n",
                     encoding="utf-8")


def _conectar(dsn: str) -> Any:
    import psycopg

    try:
        return psycopg.connect(dsn, autocommit=True)
    except psycopg.OperationalError as erro:
        raise PreCondicao(f"sem conexão com o banco: {type(erro).__name__}") from erro


def _workspace() -> Any:
    from analitico.segredos import ler_env, workspace

    try:
        return workspace(ler_env())
    except Exception as erro:
        raise PreCondicao(str(erro)) from erro


def executar(argv: Iterable[str], dsn_serving: str | None = None, dsn_oltp: str | None = None,
             cliente: Any = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m analitico.conferir")
    sub = parser.add_subparsers(dest="comando", required=True)
    p_safra = sub.add_parser("safra")
    p_safra.add_argument("--safras", type=int, default=3)
    p_safra.add_argument("--semente", type=int)
    for nome in ("safra", "roll-rate", "pd"):
        (p_safra if nome == "safra" else sub.add_parser(nome)).add_argument("--saida", type=Path)
    p_retrato = sub.add_parser("retrato")
    p_retrato.add_argument("--saida", type=Path, required=True)
    p_comparar = sub.add_parser("comparar")
    p_comparar.add_argument("--a", type=Path, required=True)
    p_comparar.add_argument("--b", type=Path, required=True)
    p_comparar.add_argument("--saida", type=Path)
    args = parser.parse_args(list(argv))
    try:
        if args.comando == "comparar":
            relatorio = comparar(*(json.loads(p.read_text(encoding="utf-8"))
                                   for p in (args.a, args.b)))
        else:
            from db.conexao import PreCondicao as SemEnv
            from db.conexao import dsn_admin, dsn_powerbi

            try:
                dsn_serving = dsn_serving or dsn_powerbi()
                if args.comando == "safra":
                    dsn_oltp = dsn_oltp or dsn_admin()
            except SemEnv as erro:
                raise PreCondicao(str(erro)) from erro
            with _conectar(dsn_serving) as serving:
                if args.comando == "safra":
                    with _conectar(dsn_oltp) as oltp:
                        relatorio = conferir_safra(serving, oltp, args.safras, args.semente)
                elif args.comando == "roll-rate":
                    relatorio = conferir_roll_rate(serving)
                elif args.comando == "pd":
                    relatorio = conferir_pd(serving, cliente or _workspace())
                else:
                    gravar(retrato(serving), args.saida)
                    log.info("retrato_gravado", str(args.saida))
                    return 0
        gravar(relatorio, args.saida)
    except PreCondicao as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    evento = "conferencia_ok" if relatorio["confere"] else "conferencia_divergente"
    resumo = {k: v for k, v in relatorio.items() if k not in ("linhas", "tabelas")}
    (log.info if relatorio["confere"] else log.erro)(evento, args.comando, **resumo)
    return 0 if relatorio["confere"] else 1


def main() -> int:
    return executar(sys.argv[1:])


if __name__ == "__main__":
    sys.exit(main())
