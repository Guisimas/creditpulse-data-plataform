"""Logs JSON estruturados do componente `simulator` (FR-033).

Cada linha é um objeto JSON em `stderr` com `momento`, `nivel`, `componente`, `evento`,
`mensagem` e os campos extras. Campos cujo nome indica credencial nunca são gravados.
"""

from __future__ import annotations

import json
import sys
from datetime import UTC, datetime
from typing import Any, TextIO

COMPONENTE = "simulator"
_CHAVES_SENSIVEIS = ("senha", "password", "secret", "token", "chave", "credencial", "dsn")


def _limpar(campos: dict[str, Any]) -> dict[str, Any]:
    return {
        chave: "<omitido>" if any(s in chave.lower() for s in _CHAVES_SENSIVEIS) else valor
        for chave, valor in campos.items()
    }


class Log:
    def __init__(self, saida: TextIO | None = None) -> None:
        self._saida = saida

    def _emitir(self, nivel: str, evento: str, mensagem: str, campos: dict[str, Any]) -> None:
        linha = {
            "momento": datetime.now(UTC).isoformat(timespec="milliseconds"),
            "nivel": nivel,
            "componente": COMPONENTE,
            "evento": evento,
            "mensagem": mensagem,
            **_limpar(campos),
        }
        destino = self._saida or sys.stderr
        print(json.dumps(linha, ensure_ascii=False, default=str), file=destino, flush=True)

    def info(self, evento: str, mensagem: str = "", **campos: Any) -> None:
        self._emitir("info", evento, mensagem, campos)

    def aviso(self, evento: str, mensagem: str = "", **campos: Any) -> None:
        self._emitir("aviso", evento, mensagem, campos)

    def erro(self, evento: str, mensagem: str = "", **campos: Any) -> None:
        self._emitir("erro", evento, mensagem, campos)
