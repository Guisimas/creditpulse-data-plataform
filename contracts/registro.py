"""Cliente mínimo do Schema Registry do Redpanda (API compatível com a da Confluent).

URL padrão `http://127.0.0.1:18081`, sobrescrita por `CONTRATOS_REGISTRO`.
"""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

TIPO = "application/vnd.schemaregistry.v1+json"


class ErroRegistro(RuntimeError):
    def __init__(self, status: int, mensagem: str) -> None:
        super().__init__(f"registro respondeu {status}: {mensagem}")
        self.status = status
        self.mensagem = mensagem


def url_padrao() -> str:
    return os.environ.get("CONTRATOS_REGISTRO", "http://127.0.0.1:18081").rstrip("/")


class Registro:
    def __init__(self, url: str | None = None, timeout: float = 30) -> None:
        self.url = (url or url_padrao()).rstrip("/")
        self.timeout = timeout

    def _pedir(self, metodo: str, caminho: str, corpo: Any = None) -> Any:
        dados = json.dumps(corpo).encode() if corpo is not None else None
        pedido = urllib.request.Request(
            self.url + caminho, data=dados, method=metodo,
            headers={"Content-Type": TIPO, "Accept": TIPO},
        )
        try:
            with urllib.request.urlopen(pedido, timeout=self.timeout) as resposta:
                texto = resposta.read().decode()
                return json.loads(texto) if texto else None
        except urllib.error.HTTPError as erro:
            texto = erro.read().decode(errors="replace")
            try:
                mensagem = json.loads(texto).get("message", texto)
            except ValueError:
                mensagem = texto
            raise ErroRegistro(erro.code, mensagem[:2000]) from erro

    @staticmethod
    def _s(subject: str) -> str:
        return urllib.parse.quote(subject, safe="")

    # ---------------------------------------------------------------- leitura
    def disponivel(self) -> bool:
        try:
            self._pedir("GET", "/subjects")
            return True
        except (OSError, ErroRegistro):
            return False

    def subjects(self) -> list[str]:
        return self._pedir("GET", "/subjects")

    def versoes(self, subject: str) -> list[int]:
        try:
            return self._pedir("GET", f"/subjects/{self._s(subject)}/versions")
        except ErroRegistro as erro:
            if erro.status == 404:
                return []
            raise

    def ultimo(self, subject: str) -> dict[str, Any]:
        """Último schema do subject, já decodificado (dict ou str para tipos primitivos)."""
        resposta = self._pedir("GET", f"/subjects/{self._s(subject)}/versions/latest")
        return json.loads(resposta["schema"])

    # ---------------------------------------------------------------- escrita
    def definir_regra(self, subject: str | None, regra: str) -> None:
        caminho = f"/config/{self._s(subject)}" if subject else "/config"
        self._pedir("PUT", caminho, {"compatibility": regra})

    def registrar(self, subject: str, schema: Any) -> int:
        resposta = self._pedir(
            "POST", f"/subjects/{self._s(subject)}/versions", {"schema": json.dumps(schema)}
        )
        return int(resposta["id"])

    def compativel(self, subject: str, schema: Any) -> tuple[bool, list[str]]:
        resposta = self._pedir(
            "POST",
            f"/compatibility/subjects/{self._s(subject)}/versions/latest?verbose=true",
            {"schema": json.dumps(schema)},
        )
        return bool(resposta.get("is_compatible")), list(resposta.get("messages") or [])

    def apagar(self, subject: str) -> None:
        for permanente in ("false", "true"):
            try:
                self._pedir("DELETE", f"/subjects/{self._s(subject)}?permanent={permanente}")
            except ErroRegistro as erro:
                if erro.status != 404:
                    raise
