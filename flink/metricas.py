"""Métricas da janela ao vivo para localizar o gargalo da latência (ADR 012, decisão 17).

Uso: `python -m flink.metricas [--duracao-min 120] [--intervalo-s 15] [--saida ARQUIVO]`
(`make metricas-janela`).

A cada intervalo, amostra:

- **Flink**: por job e vértice, o maior `busyTimeMsPerSecond` e `backPressuredTimeMsPerSecond`
  entre as subtarefas;
- **sink do serving**: os contadores do `serving.posicao_contrato` (`servingLinhas`, `servingLotes`
  e `servingMsGravando`), somados entre as subtarefas;
- **Postgres**: linhas gravadas e commits por segundo em cada banco (`pg_stat_database`) e as
  sessões ativas por tipo de espera (`pg_stat_activity`; sem espera = CPU).

A CPU e os créditos de CPU do Postgres ficam no Azure Monitor: depois da janela, rode
`make metricas-postgres INICIO=... FIM=...` na máquina do operador. Uma falha de leitura não para a
coleta, só entra na contagem de `erros`. Saída 0 com pelo menos uma amostra do Flink, 2 sem nenhuma.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from connect.latencia import percentil
from flink.log_json import Log

RAIZ = Path(__file__).resolve().parent.parent
SAIDA = RAIZ / "docs" / "evidencias" / "fase-3" / "metricas-janela.json"
OCUPADO = "busyTimeMsPerSecond"
CONTRAPRESSAO = "backPressuredTimeMsPerSecond"
CONTADORES_SINK = ("servingLinhas", "servingLotes", "servingMsGravando")

log = Log("flink")

PG_CONTADORES = (
    "SELECT datname, xact_commit, tup_inserted + tup_updated + tup_deleted "
    "FROM pg_stat_database WHERE datname = current_database()"
)
PG_ESPERAS = (
    "SELECT coalesce(wait_event_type, 'CPU'), count(*) FROM pg_stat_activity "
    "WHERE state = 'active' AND backend_type = 'client backend' AND pid <> pg_backend_pid() "
    "GROUP BY 1"
)


# ------------------------------------------------------------------ leitura


def ler_flink(flink: Any, cache: dict[str, list[dict[str, str]]],
              sinks: dict[str, dict[str, str]]) -> tuple[dict, dict[str, float]]:
    """`(job → vértice → {ocupado, contrapressao}, contadores do sink somados)`.

    `cache` guarda os vértices por job e `sinks` os ids das métricas do sink por vértice.
    """
    from flink.operar import ativos

    vertices: dict[str, dict[str, dict[str, float]]] = {}
    contadores = dict.fromkeys(CONTADORES_SINK, 0.0)
    for nome, job in ativos(flink).items():
        jid = job["jid"]
        if jid not in cache:
            cache[jid] = [{"id": v["id"], "nome": v["name"]}
                          for v in flink.detalhe(jid).get("vertices", [])]
        por_vertice: dict[str, dict[str, float]] = {}
        for v in cache[jid]:
            m = flink.metricas_subtarefas(jid, v["id"], [OCUPADO, CONTRAPRESSAO], "max")
            por_vertice[v["nome"]] = {"ocupado": m.get(OCUPADO, 0.0),
                                      "contrapressao": m.get(CONTRAPRESSAO, 0.0)}
            chave = f"{jid}/{v['id']}"
            if chave not in sinks:
                ids = flink.metricas_subtarefas(jid, v["id"])
                sinks[chave] = {c: i for i in ids for c in CONTADORES_SINK
                                if i == c or i.endswith("." + c)}
            if sinks[chave]:
                somas = flink.metricas_subtarefas(jid, v["id"], sinks[chave].values(), "sum")
                for c, i in sinks[chave].items():
                    contadores[c] += somas.get(i, 0.0)
        vertices[nome] = por_vertice
    return vertices, contadores


def ler_postgres(conexao: Any) -> dict[str, Any]:
    banco, commits, linhas = conexao.execute(PG_CONTADORES).fetchone()
    esperas = {tipo: int(n) for tipo, n in conexao.execute(PG_ESPERAS).fetchall()}
    return {"banco": banco, "commits": float(commits), "linhas": float(linhas), "esperas": esperas}


# ------------------------------------------------------------------ acúmulo


@dataclass
class Coleta:
    amostras: list[dict[str, Any]] = field(default_factory=list)
    erros: dict[str, int] = field(default_factory=dict)

    def erro(self, fonte: str) -> None:
        self.erros[fonte] = self.erros.get(fonte, 0) + 1


def _taxas(amostras: list[dict[str, Any]], obter: Callable[[dict], float | None]) -> list[float]:
    """Taxa por segundo entre amostras seguidas; um contador que volta (reinício) é ignorado."""
    taxas = []
    for antes, depois in zip(amostras, amostras[1:], strict=False):
        a, d = obter(antes), obter(depois)
        dt = depois["t"] - antes["t"]
        if a is None or d is None or dt <= 0 or d < a:
            continue
        taxas.append((d - a) / dt)
    return taxas


def _resumo(valores: list[float]) -> dict[str, float | int | None]:
    def r(v: float | None) -> float | None:
        return None if v is None else round(v, 1)

    return {"amostras": len(valores), "p50": r(percentil(valores, 50)),
            "p95": r(percentil(valores, 95)), "max": r(max(valores) if valores else None)}


def relatorio(c: Coleta, inicio: datetime, fim: datetime, intervalo_s: float) -> dict[str, Any]:
    com_flink = [a for a in c.amostras if a.get("flink") is not None]
    flink: dict[str, dict[str, Any]] = {}
    for a in com_flink:
        for job, vertices in a["flink"].items():
            for nome, m in vertices.items():
                alvo = flink.setdefault(job, {}).setdefault(
                    nome, {"ocupado": [], "contrapressao": []})
                alvo["ocupado"].append(m["ocupado"])
                alvo["contrapressao"].append(m["contrapressao"])
    flink_resumo = {
        job: {nome: {"ocupado_ms_s": _resumo(m["ocupado"]),
                     "contrapressao_ms_s": _resumo(m["contrapressao"])}
              for nome, m in sorted(vertices.items())}
        for job, vertices in sorted(flink.items())
    }

    def sink(contador: str) -> Callable[[dict], float | None]:
        return lambda a: (a.get("sink") or {}).get(contador)

    linhas = [sink("servingLinhas")(a) for a in com_flink if a.get("sink")]
    lotes = [sink("servingLotes")(a) for a in com_flink if a.get("sink")]
    ms = [sink("servingMsGravando")(a) for a in com_flink if a.get("sink")]
    d_linhas = (linhas[-1] - linhas[0]) if len(linhas) > 1 else 0.0
    d_lotes = (lotes[-1] - lotes[0]) if len(lotes) > 1 else 0.0
    d_ms = (ms[-1] - ms[0]) if len(ms) > 1 else 0.0
    duracao = com_flink[-1]["t"] - com_flink[0]["t"] if len(com_flink) > 1 else 0.0
    sink_resumo = {
        "linhas": d_linhas,
        "lotes": d_lotes,
        "ms_por_lote": round(d_ms / d_lotes, 1) if d_lotes else None,
        "linhas_por_s_gravando": round(d_linhas * 1000 / d_ms, 1) if d_ms else None,
        "fracao_do_tempo_gravando": round(d_ms / 1000 / duracao, 3) if d_ms and duracao else None,
        "linhas_por_s": _resumo(_taxas(com_flink, sink("servingLinhas"))),
    }

    postgres: dict[str, Any] = {}
    bancos = sorted({b for a in c.amostras for b in (a.get("postgres") or {})})
    for banco in bancos:
        def campo(nome: str, b: str = banco) -> Callable[[dict], float | None]:
            return lambda x: ((x.get("postgres") or {}).get(b) or {}).get(nome)

        esperas: dict[str, int] = {}
        for a in c.amostras:
            do_banco = (a.get("postgres") or {}).get(banco) or {}
            for tipo, n in (do_banco.get("esperas") or {}).items():
                esperas[tipo] = esperas.get(tipo, 0) + n
        postgres[banco] = {"linhas_por_s": _resumo(_taxas(c.amostras, campo("linhas"))),
                           "commits_por_s": _resumo(_taxas(c.amostras, campo("commits"))),
                           "sessoes_ativas_por_espera": dict(sorted(esperas.items()))}

    return {
        "inicio": inicio.isoformat(timespec="seconds"),
        "fim": fim.isoformat(timespec="seconds"),
        "intervalo_s": intervalo_s,
        "amostras": len(c.amostras),
        "amostras_flink": len(com_flink),
        "erros": dict(sorted(c.erros.items())),
        "sink_serving": sink_resumo,
        "postgres": postgres,
        "flink": flink_resumo,
        "serie": c.amostras,
    }


# ------------------------------------------------------------------ coleta


def coletar(duracao_s: float, intervalo_s: float, ler_flink_: Callable[[], tuple[dict, dict]],
            leitores_pg: Mapping[str, Callable[[], dict[str, Any]]],
            dormir: Callable[[float], None] = time.sleep,
            relogio: Callable[[], float] = time.monotonic,
            agora: Callable[[], float] = time.time) -> Coleta:
    c = Coleta()
    fim = relogio() + duracao_s
    while True:
        amostra: dict[str, Any] = {"t": round(agora(), 3), "flink": None, "sink": None,
                                   "postgres": {}}
        try:
            amostra["flink"], amostra["sink"] = ler_flink_()
        except Exception:  # noqa: BLE001 - uma leitura ruim não para 2 h de coleta
            c.erro("flink")
        for nome, ler in leitores_pg.items():
            try:
                amostra["postgres"][nome] = ler()
            except Exception:  # noqa: BLE001
                c.erro(f"postgres_{nome}")
        c.amostras.append(amostra)
        if relogio() + intervalo_s > fim:
            return c
        dormir(intervalo_s)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m flink.metricas")
    parser.add_argument("--duracao-min", type=float, default=120)
    parser.add_argument("--intervalo-s", type=float, default=15)
    parser.add_argument("--saida", type=Path, default=SAIDA)
    args = parser.parse_args(argv)

    import psycopg

    from db.conexao import PreCondicao, dsn_admin, dsn_admin_serving
    from flink.operar import Flink

    flink = Flink()
    cache: dict[str, list[dict[str, str]]] = {}
    sinks: dict[str, dict[str, str]] = {}
    try:
        oltp = psycopg.connect(dsn_admin(), autocommit=True)
        serving = psycopg.connect(dsn_admin_serving(), autocommit=True)
    except PreCondicao as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    inicio = datetime.now(UTC)
    with oltp, serving:
        coleta = coletar(args.duracao_min * 60, args.intervalo_s,
                         lambda: ler_flink(flink, cache, sinks),
                         {"oltp": lambda: ler_postgres(oltp),
                          "serving": lambda: ler_postgres(serving)})
    dados = relatorio(coleta, inicio, datetime.now(UTC), args.intervalo_s)
    args.saida.parent.mkdir(parents=True, exist_ok=True)
    args.saida.write_text(json.dumps(dados, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    log.info("metricas_coletadas", amostras=dados["amostras"],
             amostras_flink=dados["amostras_flink"], erros=dados["erros"],
             linhas_por_s_gravando=dados["sink_serving"]["linhas_por_s_gravando"])
    return 0 if dados["amostras_flink"] else 2


if __name__ == "__main__":
    sys.exit(main())
