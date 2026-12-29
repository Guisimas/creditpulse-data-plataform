"""Leitura dos arquivos versionados do Grafana, comum aos testes do painel e dos alertas."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import yaml

RAIZ = Path(__file__).resolve().parents[3]
GRAFANA = RAIZ / "observability" / "grafana"


def regras() -> dict[str, dict[str, Any]]:
    dados = yaml.safe_load((GRAFANA / "alerting" / "regras.yml").read_text(encoding="utf-8"))
    return {r["uid"]: r for g in dados["groups"] for r in g["rules"]}


def expressao(regra: dict[str, Any]) -> str:
    return next(d["model"]["expr"] for d in regra["data"] if d["refId"] == "A")


def paineis() -> list[dict[str, Any]]:
    texto = (GRAFANA / "dashboards" / "saude-do-pipeline.json").read_text(encoding="utf-8")
    return json.loads(texto)["panels"]


def painel(titulo: str) -> dict[str, Any]:
    return next(p for p in paineis() if p["title"].startswith(titulo))


def expressoes() -> dict[str, str]:
    """Todas as consultas do painel e dos alertas, com a janela do Grafana já trocada."""
    saida = {f"alerta {uid}": expressao(r) for uid, r in regras().items()}
    for p in paineis():
        for alvo in p.get("targets", []):
            saida[f"painel {p['title']} {alvo['refId']}"] = alvo["expr"].replace("$__range", "1h")
    return saida
