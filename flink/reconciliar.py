"""Reconciliação do serving com o banco.

Uso:
    python -m flink.reconciliar [--esperar-max-min 15] [--so-arquivo] [--sessao ID] [--saida ARQ]

1. Confere que o simulador está parado (saída 2 se não estiver) e espera estabilizar: atraso de
   consumo 0 em todos os grupos `flink-<job>` dos jobs rodando, por 30 s seguidos.
2. Compara, em `Decimal`, por modalidade: contratos `ativo` no `oltp` (papel `debezium`) contra a
   soma de `serving.posicao_carteira`; e, por status, `core.contrato` contra
   `serving.posicao_contrato`.
3. Confere duplicidades (chaves repetidas em `posicao_contrato`, `transicao_faixa` e `alerta`).
4. Arquivo: linhas por tabela no histórico da sessão contra as mensagens validadas.

Saída: 0 sem diferença, 1 com diferença, 2 pré-condição (simulador ligado, sem credencial).
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from flink.log_json import Log

log = Log("flink")

ESTAVEL_S = 30.0
MODALIDADES = ("consignado", "pessoal", "cartao")
STATUS = ("ativo", "liquidado", "baixado_prejuizo")


class PreCondicao(RuntimeError):
    pass


# ------------------------------------------------------------------ comparação (pura)


def comparar_modalidades(
    oltp: Mapping[str, tuple[int, Decimal]], serving: Mapping[str, tuple[int, Decimal]]
) -> dict[str, Any]:
    """`{modalidade: {qtd_oltp, qtd_serving, saldo_oltp, saldo_serving, diferenca}}`."""
    saida: dict[str, Any] = {}
    for modalidade in sorted(set(MODALIDADES) | set(oltp) | set(serving)):
        qo, so = oltp.get(modalidade, (0, Decimal("0.00")))
        qs, ss = serving.get(modalidade, (0, Decimal("0.00")))
        saida[modalidade] = {
            "qtd_oltp": qo, "qtd_serving": qs, "saldo_oltp": str(so), "saldo_serving": str(ss),
            "diferenca_qtd": qs - qo, "diferenca_saldo": str(Decimal(ss) - Decimal(so)),
        }
    return saida


def comparar_status(oltp: Mapping[str, int], serving: Mapping[str, int]) -> dict[str, Any]:
    return {
        s: {"oltp": oltp.get(s, 0), "serving": serving.get(s, 0),
            "diferenca": serving.get(s, 0) - oltp.get(s, 0)}
        for s in sorted(set(STATUS) | set(oltp) | set(serving))
    }


def diferencas(relatorio: dict[str, Any]) -> list[dict[str, Any]]:
    """Cada diferença encontrada, para o log `diferenca_encontrada`."""
    achadas = []
    for modalidade, linha in relatorio.get("por_modalidade", {}).items():
        if linha["diferenca_qtd"] != 0:
            achadas.append({"modalidade": modalidade, "campo": "qtd", "oltp": linha["qtd_oltp"],
                            "serving": linha["qtd_serving"]})
        if Decimal(linha["diferenca_saldo"]) != 0:
            achadas.append({"modalidade": modalidade, "campo": "saldo",
                            "oltp": linha["saldo_oltp"], "serving": linha["saldo_serving"]})
    for status, linha in relatorio.get("por_status", {}).items():
        if linha["diferenca"] != 0:
            achadas.append({"status": status, "campo": "qtd", "oltp": linha["oltp"],
                            "serving": linha["serving"]})
    for tabela, repetidas in relatorio.get("duplicidades", {}).items():
        if repetidas:
            achadas.append({"tabela": tabela, "campo": "duplicidade", "serving": repetidas})
    for tabela, linha in relatorio.get("arquivo", {}).items():
        if linha.get("diferenca", 0) != 0:
            achadas.append({"tabela": tabela, "campo": "arquivo", "oltp": linha["mensagens"],
                            "serving": linha["linhas"]})
    return achadas


def resumir(relatorio: Mapping[str, Any]) -> dict[str, int]:
    """`perdidos` e `duplicados`: a soma das diferenças de quantidade e de chaves repetidas.

    Um saldo divergente com a quantidade certa também é uma mudança perdida, e conta como uma.
    """
    perdidos = duplicados = 0
    for d in diferencas(dict(relatorio)):
        if d["campo"] == "duplicidade":
            duplicados += int(d["serving"])
        elif d["campo"] == "saldo":
            perdidos += 1
        else:
            perdidos += abs(int(d["oltp"]) - int(d["serving"]))
    return {"perdidos": perdidos, "duplicados": duplicados}


def gravar_resumo(relatorio: Mapping[str, Any]) -> None:
    """O resumo que o painel mostra. Falhar aqui não muda o resultado da reconciliação."""
    from flink import sessao

    contagens = resumir(relatorio)
    try:
        sessao.gravar_estado("reconciliacao", {
            "momento": relatorio["momento"], "sessao": sessao.id_atual(), **contagens,
            "ok": not any(contagens.values())})
    except Exception as erro:  # noqa: BLE001
        log.aviso("resumo_nao_gravado", f"{type(erro).__name__}: {erro}"[:300])


# ------------------------------------------------------------------ estabilização


def esperar_estavel(
    atraso: Callable[[], Mapping[str, int | None]],
    estavel_s: float = ESTAVEL_S,
    maximo_s: float = 900,
    passo_s: float = 5,
    relogio: Callable[[], float] = time.monotonic,
    dormir: Callable[[float], None] = time.sleep,
) -> float:
    """Espera atraso 0 em todos os grupos por `estavel_s` seguidos; devolve o tempo de espera."""
    inicio = relogio()
    zerado_desde: float | None = None
    while True:
        agora = relogio()
        valores = atraso()
        if valores and all(v == 0 for v in valores.values()):
            zerado_desde = agora if zerado_desde is None else zerado_desde
            if agora - zerado_desde >= estavel_s:
                return agora - inicio
        else:
            zerado_desde = None
        if agora - inicio >= maximo_s:
            raise TimeoutError(
                f"o atraso de consumo não zerou em {maximo_s:.0f} s: {dict(valores)}")
        dormir(passo_s)


# ------------------------------------------------------------------ leituras


def ler_oltp(dsn: str) -> tuple[dict[str, tuple[int, Decimal]], dict[str, int]]:
    import psycopg

    from flink.contratos import produtos_csv

    produtos = {
        int(linha.split(",")[0]): linha.split(",")[1]
        for linha in produtos_csv().strip().splitlines()[1:]
    }
    por_modalidade: dict[str, tuple[int, Decimal]] = {}
    with psycopg.connect(dsn, autocommit=True) as conn:
        for produto, qtd, saldo in conn.execute(
            "SELECT produto_id, count(*), coalesce(sum(saldo_devedor), 0) FROM core.contrato "
            "WHERE status = 'ativo' GROUP BY produto_id"
        ):
            q, s = por_modalidade.get(produtos[produto], (0, Decimal("0.00")))
            por_modalidade[produtos[produto]] = (q + qtd, s + saldo)
        por_status = dict(conn.execute(
            "SELECT status, count(*) FROM core.contrato GROUP BY status").fetchall())
    return por_modalidade, por_status


def ler_serving(dsn: str) -> tuple[dict[str, tuple[int, Decimal]], dict[str, int], dict[str, int]]:
    import psycopg

    with psycopg.connect(dsn, autocommit=True) as conn:
        por_modalidade = {
            m: (int(q), s) for m, q, s in conn.execute(
                "SELECT modalidade, sum(qtd_contratos), sum(saldo_total) "
                "FROM serving.posicao_carteira GROUP BY modalidade")
        }
        por_status = dict(conn.execute(
            "SELECT status, count(*) FROM serving.posicao_contrato GROUP BY status").fetchall())
        duplicidades = {}
        for tabela, chave in (("posicao_contrato", "contrato_id"), ("transicao_faixa", "evento_id"),
                              ("alerta", "alerta_id")):
            duplicidades[tabela] = conn.execute(
                f"SELECT count(*) FROM (SELECT {chave} FROM serving.{tabela} "
                f"GROUP BY {chave} HAVING count(*) > 1) d").fetchone()[0]
    return por_modalidade, por_status, duplicidades


def atraso_dos_jobs() -> dict[str, int | None]:
    from flink import operar

    rodando = operar.ativos(operar.Flink())
    return operar.atraso_por_grupo(f"flink-{nome}" for nome in rodando)


# ------------------------------------------------------------------ comando


def reconciliar(
    dsn_oltp: str, dsn_serving: str, sessao: str, esperar_max_min: float = 15,
    espera_simulador_s: float = 30,
    atraso: Callable[[], Mapping[str, int | None]] = atraso_dos_jobs,
) -> dict[str, Any]:
    from connect.reconciliar import SimuladorLigado, conferir_simulador_parado

    try:
        conferir_simulador_parado(dsn_oltp, espera_simulador_s)
    except SimuladorLigado as erro:
        raise PreCondicao(str(erro)) from None
    espera = esperar_estavel(atraso, maximo_s=esperar_max_min * 60)
    log.info("estabilizado", espera_s=round(espera, 1))
    oltp_mod, oltp_status = ler_oltp(dsn_oltp)
    serv_mod, serv_status, duplicidades = ler_serving(dsn_serving)
    return {
        "sessao": sessao,
        "momento": datetime.now(UTC).isoformat(timespec="seconds"),
        "por_modalidade": comparar_modalidades(oltp_mod, serv_mod),
        "por_status": comparar_status(oltp_status, serv_status),
        "duplicidades": duplicidades,
    }


def concluir(relatorio: dict[str, Any], saida: Path | None) -> int:
    achadas = diferencas(relatorio)
    for d in achadas:
        log.aviso("diferenca_encontrada", **d)
    relatorio["ok"] = not achadas
    texto = json.dumps(relatorio, indent=2, ensure_ascii=False)
    if saida:
        saida.parent.mkdir(parents=True, exist_ok=True)
        saida.write_text(texto + "\n", encoding="utf-8")
    print(texto)
    log.info("reconciliacao_concluida", ok=relatorio["ok"], sessao=relatorio.get("sessao"))
    return 0 if relatorio["ok"] else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m flink.reconciliar")
    parser.add_argument("--esperar-max-min", type=float, default=15)
    parser.add_argument("--so-arquivo", action="store_true")
    parser.add_argument("--sessao", default=datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ"))
    parser.add_argument("--saida", type=Path)
    args = parser.parse_args(argv)
    from db.conexao import PreCondicao as PreCondicaoDb
    from db.conexao import dsn_admin_serving, dsn_debezium

    try:
        if args.so_arquivo:
            from flink.arquivo import reconciliar_arquivo

            relatorio = {"sessao": args.sessao, "arquivo": reconciliar_arquivo(args.sessao)}
        else:
            relatorio = reconciliar(dsn_debezium(), dsn_admin_serving(), args.sessao,
                                    args.esperar_max_min)
            # Parte 4: o arquivo da sessão contra os tópicos validados.
            from flink.arquivo import reconciliar_arquivo

            relatorio["arquivo"] = reconciliar_arquivo(args.sessao)
            gravar_resumo(relatorio)
        return concluir(relatorio, args.saida)
    except (PreCondicao, PreCondicaoDb) as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    except Exception as erro:
        log.erro("reconciliacao_falhou", f"{type(erro).__name__}: {erro}"[:800])
        return 1


if __name__ == "__main__":
    sys.exit(main())
