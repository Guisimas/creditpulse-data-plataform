"""Convenções dos contratos.

- Um arquivo `.avsc` por subject do registro, com o nome igual ao subject (TopicNameStrategy):
  `contracts/<grupo>/<tópico>-key.avsc` e `contracts/<grupo>/<tópico>-value.avsc`.
- Grupo `cdc` para os tópicos de captura e operacionais; `dominio` para os eventos `credito.*`.
- Fase 3: grupo `valido` para os tópicos validados `valido.*` (gerados por
  `python -m flink.contratos gerar`) e `interno` para os tópicos internos do Flink (`interno.*`).
- A regra de compatibilidade vem do prefixo do tópico.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from pathlib import Path
from typing import Any

PASTA = Path(__file__).resolve().parent
SUFIXOS = ("-key", "-value")

# (prefixo do tópico, grupo, regra). A ordem importa: o primeiro que casar vale.
_REGRAS = (
    ("cdc.", "cdc", "BACKWARD"),
    ("__debezium-heartbeat.", "cdc", "BACKWARD"),
    ("credito.", "dominio", "BACKWARD_TRANSITIVE"),
    ("valido.", "valido", "BACKWARD"),
    ("interno.", "interno", "BACKWARD"),
)
GRUPOS = ("cdc", "dominio", "valido", "interno")


def topico_de(subject: str) -> str:
    for sufixo in SUFIXOS:
        if subject.endswith(sufixo):
            return subject[: -len(sufixo)]
    raise ValueError(f"subject sem sufixo -key ou -value: {subject}")


def _classificar(subject: str) -> tuple[str, str]:
    topico = topico_de(subject)
    for prefixo, grupo, regra in _REGRAS:
        if topico.startswith(prefixo):
            return grupo, regra
    raise ValueError(
        "subject sem prefixo conhecido (cdc., credito., valido., interno., "
        f"__debezium-heartbeat.): {subject}"
    )


def regra(subject: str) -> str:
    return _classificar(subject)[1]


def grupo(subject: str) -> str:
    return _classificar(subject)[0]


def arquivo(subject: str, raiz: Path = PASTA) -> Path:
    return raiz / grupo(subject) / f"{subject}.avsc"


def subject_de(caminho: Path) -> str:
    subject = caminho.name.removesuffix(".avsc")
    _classificar(subject)
    return subject


def subjects_esperados(topicos: Iterable[Any]) -> list[str]:
    """Os subjects `-key` e `-value` de cada tópico com schema (`connect/topicos.toml`)."""
    return [f"{t.nome}{s}" for t in topicos if t.schema for s in SUFIXOS]


def arquivos(raiz: Path = PASTA) -> list[Path]:
    return sorted(p for g in GRUPOS for p in (raiz / g).glob("*.avsc"))


def canonico(schema: Any) -> str:
    """JSON canônico dos contratos versionados: chaves ordenadas, indentação 2, `\n` final."""
    return json.dumps(schema, indent=2, sort_keys=True, ensure_ascii=False) + "\n"
