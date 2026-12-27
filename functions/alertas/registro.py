"""Logs JSON da função de envio, no mesmo formato dos outros componentes.

Cada linha é um objeto JSON com `momento`, `nivel`, `componente`, `evento`, `mensagem` e os campos
extras, emitido pelo `logging` (o runtime da Function o envia ao Log Analytics). Campos cujo nome
indica credencial nunca são gravados, e qualquer URL de webhook do Discord vira `<webhook>`.
"""

from __future__ import annotations

import json
import logging
import re
from datetime import UTC, datetime
from typing import Any

COMPONENTE = "funcao-alertas"
_CHAVES_SENSIVEIS = ("senha", "password", "secret", "token", "chave", "credencial", "dsn",
                     "webhook")
PADRAO_WEBHOOK = re.compile(r"https?://(?:[\w.-]+\.)?discord(?:app)?\.com/api/webhooks/\S*",
                            re.IGNORECASE)


def mascarar_webhook(texto: str) -> str:
    return PADRAO_WEBHOOK.sub("<webhook>", texto)


class FiltroWebhook(logging.Filter):
    """Troca a URL do webhook por `<webhook>` em qualquer registro, inclusive de bibliotecas."""

    def filter(self, registro: logging.LogRecord) -> bool:
        try:
            mensagem = registro.getMessage()
        except Exception:  # noqa: BLE001 - registro malformado não pode derrubar o envio
            return True
        limpa = mascarar_webhook(mensagem)
        if limpa != mensagem:
            registro.msg, registro.args = limpa, None
        return True


def configurar_logs() -> None:
    """No INFO, o httpx registra a URL completa do pedido, que é o segredo: fica em WARNING."""
    for nome in ("httpx", "httpcore"):
        logging.getLogger(nome).setLevel(logging.WARNING)
    filtro = FiltroWebhook()
    raiz = logging.getLogger()
    if not any(isinstance(f, FiltroWebhook) for f in raiz.filters):
        raiz.addFilter(filtro)
    for manipulador in raiz.handlers:
        if not any(isinstance(f, FiltroWebhook) for f in manipulador.filters):
            manipulador.addFilter(filtro)


def _limpar(campos: dict[str, Any]) -> dict[str, Any]:
    limpos: dict[str, Any] = {}
    for chave, valor in campos.items():
        if any(s in chave.lower() for s in _CHAVES_SENSIVEIS):
            limpos[chave] = "<omitido>"
        elif isinstance(valor, str):
            limpos[chave] = mascarar_webhook(valor)
        else:
            limpos[chave] = valor
    return limpos


class Log:
    def __init__(self, logger: logging.Logger | None = None) -> None:
        self._logger = logger or logging.getLogger("creditpulse.alertas")

    def _emitir(self, nivel: str, evento: str, mensagem: str, campos: dict[str, Any]) -> None:
        linha = {
            "momento": datetime.now(UTC).isoformat(timespec="milliseconds"),
            "nivel": nivel,
            "componente": COMPONENTE,
            "evento": evento,
            "mensagem": mascarar_webhook(mensagem),
            **_limpar(campos),
        }
        texto = json.dumps(linha, ensure_ascii=False, default=str)
        nivel_logging = {"info": logging.INFO, "aviso": logging.WARNING}.get(nivel, logging.ERROR)
        self._logger.log(nivel_logging, texto)

    def info(self, evento: str, mensagem: str = "", **campos: Any) -> None:
        self._emitir("info", evento, mensagem, campos)

    def aviso(self, evento: str, mensagem: str = "", **campos: Any) -> None:
        self._emitir("aviso", evento, mensagem, campos)

    def erro(self, evento: str, mensagem: str = "", **campos: Any) -> None:
        self._emitir("erro", evento, mensagem, campos)
