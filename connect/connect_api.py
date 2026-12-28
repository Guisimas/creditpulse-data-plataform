"""Cliente REST do Kafka Connect (`http://127.0.0.1:8083`, ou `CONNECT_URL`).

O trace de falha que sai daqui é higienizado: host do banco, usuário e qualquer valor de senha
viram marcadores antes de chegar ao log.
"""

from __future__ import annotations

import json
import os
import re
import time
import urllib.error
import urllib.request
from typing import Any

CONECTOR = "creditpulse-cdc"

_PADROES = [
    (re.compile(r"(?i)(password|senha)(\s*[=:]\s*)([\"']?)[^\s\"',;]+"), r"\1\2\3<mascarado>"),
    (re.compile(r"(?i)postgres(?:ql)?://[^\s\"'<>]+"), "<string-conexao>"),
    (re.compile(r"(?i)\b[\w-]+\.postgres\.database\.azure\.com\b"), "<host-banco>"),
    (re.compile(r"(?i)(user(?:name)?\s*[=:\"]\s*\"?)([\w.-]+)"), r"\1<usuario>"),
]


def higienizar(texto: str, segredos: tuple[str, ...] = ()) -> str:
    """Remove senha, host e usuário de um trace; `segredos` são valores literais a esconder."""
    for valor in segredos:
        if valor:
            texto = texto.replace(valor, "<mascarado>")
    for padrao, troca in _PADROES:
        texto = padrao.sub(troca, texto)
    return texto


def resumir_trace(trace: str, limite: int = 2000) -> str:
    """Primeira linha e cada `Caused by:` de um stack trace Java, sem as linhas `at ...`.

    O motivo real de uma falha (por exemplo, o schema recusado pelo registro) costuma estar no
    último `Caused by:`, depois de dezenas de linhas de pilha; cortar o trace bruto o perderia.
    """
    linhas = [linha.strip() for linha in trace.splitlines() if linha.strip()]
    if not linhas:
        return ""
    causas = [linhas[0]] + [linha for linha in linhas[1:] if linha.startswith("Caused by:")]
    # Cada causa vai cortada: algumas trazem o schema Avro inteiro e esconderiam as seguintes.
    return "\n".join(c if len(c) <= 300 else c[:300] + " …" for c in causas)[:limite]


def _segredos_do_ambiente() -> tuple[str, ...]:
    return tuple(v for k, v in os.environ.items() if k.endswith("_SENHA") or k == "PG_HOST")


class ErroConnect(RuntimeError):
    pass


class Connect:
    def __init__(self, url: str | None = None, timeout: float = 30) -> None:
        self.url = (url or os.environ.get("CONNECT_URL", "http://127.0.0.1:8083")).rstrip("/")
        self.timeout = timeout

    def _pedir(self, metodo: str, caminho: str, corpo: Any = None) -> Any:
        dados = json.dumps(corpo).encode() if corpo is not None else None
        pedido = urllib.request.Request(
            self.url + caminho, data=dados, method=metodo,
            headers={"Content-Type": "application/json"},
        )
        try:
            with urllib.request.urlopen(pedido, timeout=self.timeout) as resposta:
                texto = resposta.read().decode()
                return json.loads(texto) if texto else None
        except urllib.error.HTTPError as erro:
            if erro.code == 404:
                return None
            corpo_erro = higienizar(erro.read().decode(errors="replace"), _segredos_do_ambiente())
            raise ErroConnect(
                f"Kafka Connect {metodo} {caminho}: {erro.code} {corpo_erro[:800]}"
            ) from None
        except OSError as erro:
            raise ErroConnect(
                f"Kafka Connect indisponível em {self.url}: rode `make up` ({erro})"
            ) from None

    def disponivel(self) -> bool:
        try:
            self._pedir("GET", "/connectors")
            return True
        except ErroConnect:
            return False

    def existe(self, nome: str = CONECTOR) -> bool:
        return self._pedir("GET", f"/connectors/{nome}") is not None

    def configurar(self, config: dict[str, str], nome: str = CONECTOR) -> None:
        self._pedir("PUT", f"/connectors/{nome}/config", config)

    def config(self, nome: str = CONECTOR) -> dict[str, str] | None:
        return self._pedir("GET", f"/connectors/{nome}/config")

    def remover(self, nome: str = CONECTOR, apagar_posicoes: bool = True) -> bool:
        """Remove o conector. Por padrão, antes apaga as posições salvas (KIP-875).

        Sem isso, um conector novo com o mesmo nome retomaria da posição antiga, mesmo com um
        slot novo, e abriria uma lacuna; com as posições apagadas, ele refaz o retrato.
        """
        if not self.existe(nome):
            return False
        if apagar_posicoes:
            self._pedir("PUT", f"/connectors/{nome}/stop")
            self.esperar_estado(nome, "STOPPED")
            self._pedir("DELETE", f"/connectors/{nome}/offsets")
        self._pedir("DELETE", f"/connectors/{nome}")
        return True

    def esperar_estado(self, nome: str, alvo: str, timeout_s: float = 60) -> None:
        limite = time.monotonic() + timeout_s
        while time.monotonic() < limite:
            estado = self.estado(nome)
            if estado and estado["conector"] == alvo:
                return
            time.sleep(1)
        raise ErroConnect(f"conector {nome} não chegou a {alvo} em {timeout_s:.0f} s")

    def estado(self, nome: str = CONECTOR) -> dict[str, Any] | None:
        """`{"conector": estado, "tarefas": [estados], "motivo": trace higienizado ou None}`."""
        bruto = self._pedir("GET", f"/connectors/{nome}/status")
        if bruto is None:
            return None
        tarefas = bruto.get("tasks", [])
        falha = next((t for t in tarefas if t.get("state") == "FAILED"), None)
        if falha is None and bruto["connector"].get("state") == "FAILED":
            falha = bruto["connector"]
        motivo = None
        if falha:
            motivo = higienizar(resumir_trace(falha.get("trace", "")), _segredos_do_ambiente())
        return {
            "conector": bruto["connector"].get("state"),
            "tarefas": [t.get("state") for t in tarefas],
            "motivo": motivo,
        }

    def parar(self, nome: str = CONECTOR) -> None:
        """Para sem apagar nada: as posições e o slot ficam, ao contrário de `remover`."""
        self._pedir("PUT", f"/connectors/{nome}/stop")

    def retomar(self, nome: str = CONECTOR) -> None:
        self._pedir("PUT", f"/connectors/{nome}/resume")

    def posicao(self, nome: str = CONECTOR) -> Any:
        """A posição salva da captura, de onde ela retoma."""
        return self._pedir("GET", f"/connectors/{nome}/offsets")

    def reiniciar_falhas(self, nome: str = CONECTOR) -> None:
        """Religa só o que está em FAILED. A posição não muda: a captura retoma do slot."""
        self._pedir("POST", f"/connectors/{nome}/restart?includeTasks=true&onlyFailed=true")

    def esperar_rodando(self, nome: str = CONECTOR, timeout_s: float = 180) -> dict[str, Any]:
        limite = time.monotonic() + timeout_s
        ultimo: dict[str, Any] | None = None
        while time.monotonic() < limite:
            ultimo = self.estado(nome)
            if ultimo:
                if ultimo["motivo"]:
                    raise ErroConnect(f"conector falhou: {ultimo['motivo']}")
                if ultimo["conector"] == "RUNNING" and ultimo["tarefas"] and all(
                    t == "RUNNING" for t in ultimo["tarefas"]
                ):
                    return ultimo
            time.sleep(2)
        raise ErroConnect(f"conector não chegou a RUNNING em {timeout_s:.0f} s: {ultimo}")

    def esperar_removido(self, nome: str = CONECTOR, timeout_s: float = 60) -> None:
        limite = time.monotonic() + timeout_s
        while time.monotonic() < limite:
            if not self.existe(nome):
                return
            time.sleep(1)
        raise ErroConnect(f"conector {nome} não saiu em {timeout_s:.0f} s")
