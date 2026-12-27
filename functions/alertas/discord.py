"""Envio de uma mensagem ao webhook do Discord, com limite de taxa, tentativas e orçamento.

O resultado diz se a mensagem saiu, se comprovadamente não saiu, ou se não dá para saber
(`incerto`: o pedido foi enviado e a resposta não chegou). Só no primeiro caso há `mensagem_id`.

Regras:

- tempo limite de 5 s por pedido; `?wait=true` faz o Discord devolver `id` e `timestamp`;
- 429: espera o `retry_after` informado, até 10 s por vez, e tenta de novo;
- 5xx ou falha de conexão antes do envio: até 3 novas tentativas, com 1, 2 e 4 s de espera;
- outro 4xx: falha na hora;
- orçamento de 25 s por envio: uma espera que passaria dele encerra com `orcamento_esgotado`.

A URL do webhook nunca aparece em log nem no motivo da falha.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import httpx

TEMPO_LIMITE_S = 5.0
ESPERA_MAX_429_S = 10.0
ESPERAS_5XX_S = (1.0, 2.0, 4.0)
ORCAMENTO_S = 25.0

# Erros de antes do pedido sair: comprovadamente não enviado, pode tentar de novo.
_ANTES_DO_ENVIO = (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout)
# Erros depois do pedido sair: a mensagem pode ou não ter sido criada.
_DEPOIS_DO_ENVIO = (httpx.ReadTimeout, httpx.WriteTimeout, httpx.ReadError, httpx.WriteError,
                    httpx.RemoteProtocolError)


@dataclass(frozen=True)
class Resultado:
    situacao: str  # "enviado", "falhou" ou "incerto"
    tentativas: int
    mensagem_id: str | None = None
    enviado_em: datetime | None = None
    motivo: str | None = None

    @property
    def enviado(self) -> bool:
        return self.situacao == "enviado"


def _retry_after(resposta: httpx.Response) -> float:
    try:
        corpo = resposta.json()
        if isinstance(corpo, Mapping) and corpo.get("retry_after") is not None:
            return float(corpo["retry_after"])
    except ValueError:
        pass
    cabecalho = resposta.headers.get("retry-after")
    try:
        return float(cabecalho) if cabecalho else 1.0
    except ValueError:
        return 1.0


def _mensagem(resposta: httpx.Response) -> tuple[str, datetime]:
    corpo = resposta.json()
    mensagem_id = str(corpo["id"])
    enviado_em = datetime.fromisoformat(str(corpo["timestamp"]).replace("Z", "+00:00"))
    return mensagem_id, enviado_em


def enviar(
    url: str,
    corpo: Mapping[str, Any],
    *,
    cliente: httpx.Client | None = None,
    dormir: Callable[[float], None] = time.sleep,
    relogio: Callable[[], float] = time.monotonic,
    orcamento_s: float = ORCAMENTO_S,
) -> Resultado:
    proprio = cliente is None
    cliente = cliente or httpx.Client(timeout=TEMPO_LIMITE_S)
    inicio = relogio()
    tentativas = 0
    falhas_5xx = 0
    try:
        while True:
            tentativas += 1
            try:
                resposta = cliente.post(url, params={"wait": "true"}, json=dict(corpo),
                                        timeout=TEMPO_LIMITE_S)
            except _ANTES_DO_ENVIO:
                espera, motivo = _espera_5xx(falhas_5xx), "conexao_recusada"
                falhas_5xx += 1
            except _DEPOIS_DO_ENVIO:
                return Resultado("incerto", tentativas, motivo="envio_incerto")
            else:
                if 200 <= resposta.status_code < 300:
                    try:
                        mensagem_id, enviado_em = _mensagem(resposta)
                    except (ValueError, KeyError):
                        # A mensagem foi criada, mas a resposta não diz qual: não reenviar.
                        return Resultado("incerto", tentativas, motivo="envio_incerto")
                    return Resultado("enviado", tentativas, mensagem_id=mensagem_id,
                                     enviado_em=enviado_em)
                if resposta.status_code == 429:
                    espera = min(_retry_after(resposta), ESPERA_MAX_429_S)
                    motivo = "http_429"
                elif resposta.status_code >= 500:
                    espera, motivo = _espera_5xx(falhas_5xx), f"http_{resposta.status_code}"
                    falhas_5xx += 1
                else:
                    return Resultado("falhou", tentativas, motivo=f"http_{resposta.status_code}")
            if espera is None:
                return Resultado("falhou", tentativas, motivo=motivo)
            if relogio() - inicio + espera > orcamento_s:
                return Resultado("falhou", tentativas, motivo="orcamento_esgotado")
            dormir(espera)
    finally:
        if proprio:
            cliente.close()


def _espera_5xx(falhas: int) -> float | None:
    return ESPERAS_5XX_S[falhas] if falhas < len(ESPERAS_5XX_S) else None
