"""CPU, créditos de CPU e E/S do Postgres numa janela, pelo Azure Monitor (ADR 012, decisão 17).

Uso: `python -m infra.metricas_postgres (--janela ARQUIVO.json | --inicio ISO --fim ISO)
[--saida ARQUIVO]` (`make metricas-postgres`).

Roda na máquina do operador (com `az login`), depois da janela e antes do `make infra-down`: as
métricas somem com o servidor. `--janela` lê `inicio` e `fim` de um relatório da janela, como o
`latencia-e2e.json`. Uma métrica que o Azure não devolve fica com `erro`, e as outras seguem.
Saída 0 se a CPU veio, 1 se não veio, 2 por pré-condição.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Callable, Iterable
from datetime import datetime
from pathlib import Path
from typing import Any

from infra.log_json import Log
from infra.operar import Falha, PreCondicao, az, ler_env, saidas_terraform

RAIZ = Path(__file__).resolve().parent.parent
SAIDA = RAIZ / "docs" / "evidencias" / "fase-3" / "metricas-postgres.json"
# Médias por minuto. Os créditos só existem nos servidores burstable (B1ms).
METRICAS = ("cpu_percent", "cpu_credits_remaining", "cpu_credits_consumed", "memory_percent",
            "iops", "disk_queue_depth", "active_connections")

log = Log()


def ler_janela(caminho: Path) -> tuple[str, str]:
    dados = json.loads(caminho.read_text(encoding="utf-8"))
    return dados["inicio"], dados["fim"]


def serie(resposta: dict[str, Any]) -> list[tuple[str, float]]:
    """`az monitor metrics list` → `[(instante, média)]`, sem os minutos vazios."""
    pontos = []
    for valor in resposta.get("value", []):
        for ts in valor.get("timeseries", []):
            for d in ts.get("data", []):
                if d.get("average") is not None:
                    pontos.append((d["timeStamp"], float(d["average"])))
    return pontos


def resumo(pontos: list[tuple[str, float]]) -> dict[str, Any]:
    valores = sorted(v for _, v in pontos)
    if not valores:
        return {"minutos": 0}
    p95 = valores[max(1, -(-95 * len(valores) // 100)) - 1]
    return {"minutos": len(valores), "media": round(sum(valores) / len(valores), 2),
            "p95": round(p95, 2), "min": round(valores[0], 2), "max": round(valores[-1], 2)}


def coletar(recurso: str, inicio: str, fim: str, assinatura: str,
            metricas: Iterable[str] = METRICAS,
            chamar: Callable[..., str] = az) -> dict[str, Any]:
    saida: dict[str, Any] = {}
    for metrica in metricas:
        try:
            bruto = chamar("monitor", "metrics", "list", "--resource", recurso, "--metric", metrica,
                           "--start-time", inicio, "--end-time", fim, "--interval", "PT1M",
                           "--aggregation", "Average", "--subscription", assinatura, "-o", "json")
            pontos = serie(json.loads(bruto or "{}"))
            saida[metrica] = {**resumo(pontos), "serie": pontos}
        except (Falha, json.JSONDecodeError, OSError) as erro:
            saida[metrica] = {"erro": type(erro).__name__}
    return saida


def recurso_postgres(assinatura: str) -> str:
    saidas = saidas_terraform()
    grupo, host = saidas.get("resource_group"), saidas.get("pg_host")
    if not grupo or not host:
        raise PreCondicao("ambiente sem Postgres no estado do Terraform: rode `make infra-up`")
    nome = host.split(".", 1)[0]
    return az("postgres", "flexible-server", "show", "-g", grupo, "-n", nome,
              "--subscription", assinatura, "--query", "id", "-o", "tsv")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m infra.metricas_postgres")
    parser.add_argument("--janela", type=Path)
    parser.add_argument("--inicio")
    parser.add_argument("--fim")
    parser.add_argument("--saida", type=Path, default=SAIDA)
    args = parser.parse_args(argv)
    try:
        if args.janela:
            inicio, fim = ler_janela(args.janela)
        elif args.inicio and args.fim:
            inicio, fim = args.inicio, args.fim
        else:
            raise PreCondicao("informe --janela ARQUIVO ou --inicio e --fim (ISO 8601)")
        for instante in (inicio, fim):
            datetime.fromisoformat(instante)
        assinatura = ler_env().get("SUBSCRIPTION_ID")
        if not assinatura:
            raise PreCondicao("preencha SUBSCRIPTION_ID no .env")
        recurso = recurso_postgres(assinatura)
    except (PreCondicao, Falha, ValueError, OSError) as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    metricas = coletar(recurso, inicio, fim, assinatura)
    dados = {"inicio": inicio, "fim": fim, "servidor": recurso.rsplit("/", 1)[-1],
             "metricas": metricas}
    args.saida.parent.mkdir(parents=True, exist_ok=True)
    args.saida.write_text(json.dumps(dados, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    cpu = metricas.get("cpu_percent", {})
    log.info("metricas_postgres", servidor=dados["servidor"], cpu_media=cpu.get("media"),
             cpu_max=cpu.get("max"),
             creditos_min=metricas.get("cpu_credits_remaining", {}).get("min"))
    return 0 if cpu.get("minutos") else 1


if __name__ == "__main__":
    sys.exit(main())
