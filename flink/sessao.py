"""Identidade da sessão: do `make up` ao `make down`.

Os tópicos do Redpanda vivem no contêiner, sem volume, então cada sessão tem um cluster novo, e o
identificador dele marca o que só vale dentro dela: a última reconciliação e os pontos de replay.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

RAIZ = Path(__file__).resolve().parent.parent


def id_atual() -> str:
    """Identificador do cluster Kafka em uso; erro do cliente se o broker não responder."""
    from connect.topicos import admin_padrao

    return str(admin_padrao().list_topics(timeout=10).cluster_id)


def pasta_estado() -> Path:
    """Onde os comandos deixam o que o `monitor-saude` lê (montada só para leitura nele)."""
    return Path(os.environ.get("MONITOR_ESTADO") or RAIZ / "observability" / ".estado")


def gravar_estado(nome: str, dados: dict[str, Any]) -> Path:
    """Grava `<nome>.json` de uma vez, para o monitor nunca ler um arquivo pela metade."""
    pasta = pasta_estado()
    pasta.mkdir(parents=True, exist_ok=True)
    provisorio = pasta / f".{nome}.tmp"
    provisorio.write_text(json.dumps(dados, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return provisorio.replace(pasta / f"{nome}.json")


def ler_estado(nome: str) -> dict[str, Any] | None:
    try:
        return json.loads((pasta_estado() / f"{nome}.json").read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
