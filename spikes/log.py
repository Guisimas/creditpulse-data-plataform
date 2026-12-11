"""Logger JSON estruturado dos scripts da fase 0 (princípio VI).

Cada linha é um objeto JSON com `momento`, `nivel`, `verificacao_id`, `execucao` e `mensagem`.
Campos cujo nome indica credencial nunca são gravados (FR-010).
"""

from __future__ import annotations

import json
import sys
from typing import Any, TextIO

from spikes.config import agora, iso

_CHAVES_SENSIVEIS = ("senha", "password", "secret", "token", "sas", "chave", "credencial")


def _limpar(campos: dict[str, Any]) -> dict[str, Any]:
    return {
        chave: "<omitido>" if any(s in chave.lower() for s in _CHAVES_SENSIVEIS) else valor
        for chave, valor in campos.items()
    }


class Log:
    def __init__(
        self,
        verificacao_id: str | None = None,
        execucao: int | None = None,
        saida: TextIO | None = None,
    ) -> None:
        self.verificacao_id = verificacao_id
        self.execucao = execucao
        self._saida = saida

    def _emitir(self, nivel: str, mensagem: str, campos: dict[str, Any]) -> None:
        linha = {
            "momento": iso(agora()),
            "nivel": nivel,
            "verificacao_id": self.verificacao_id,
            "execucao": self.execucao,
            "mensagem": mensagem,
            **_limpar(campos),
        }
        destino = self._saida or sys.stderr
        print(json.dumps(linha, ensure_ascii=False, default=str), file=destino, flush=True)

    def info(self, mensagem: str, **campos: Any) -> None:
        self._emitir("info", mensagem, campos)

    def aviso(self, mensagem: str, **campos: Any) -> None:
        self._emitir("aviso", mensagem, campos)

    def erro(self, mensagem: str, **campos: Any) -> None:
        self._emitir("erro", mensagem, campos)
