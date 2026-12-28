"""Corpo da mensagem do canal de alertas (webhook do Discord).

Formato isolado: trocar de canal é trocar este módulo e a URL. Um alerta de rajada ou de
concentração vira uma mensagem; as entradas em mais de 90 dias de um fechamento viram um resumo.
Nenhuma saída traz CPF em claro, identificador de dispositivo completo, nome de cliente nem a URL
do webhook. Os limites do Discord são conferidos antes do envio.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

FUSO = ZoneInfo("America/Sao_Paulo")
USUARIO = "CreditPulse"
CORES = {"CRITICO": 0xC0392B, "ATENCAO": 0xE67E22, "INFO": 0x2E86C1}
TITULOS = {
    "VELOCITY_CHECK": "Rajada de propostas",
    "CONCENTRACAO": "Concentração de originação",
    "FAIXA_ATRASO": "Entrada em mais de 90 dias",
}
MAX_CONTRATOS = 10
MAX_SEGMENTOS = 3

# Limites do Discord para um embed.
LIMITE_TITULO = 256
LIMITE_DESCRICAO = 4096
LIMITE_CAMPOS = 25
LIMITE_NOME_CAMPO = 256
LIMITE_VALOR_CAMPO = 1024
LIMITE_RODAPE = 2048
LIMITE_TOTAL = 6000

_CPF_EM_CLARO = re.compile(r"\d{3}\.?\d{3}\.?\d{3}-?\d{2}")
_FORMATACAO = re.compile(r"[\\*_~|>#`]")
_WEBHOOK = re.compile(r"discord(app)?\.com/api/webhooks", re.IGNORECASE)


class MensagemInvalida(ValueError):
    """O corpo montado passou de um limite ou trouxe dado que não pode sair."""


@dataclass(frozen=True)
class Segmento:
    modalidade: str
    uf: str
    qtd: int


@dataclass(frozen=True)
class ContratoResumo:
    contrato_id: str
    saldo: Decimal


@dataclass(frozen=True)
class Resumo:
    resumo_id: str
    data_referencia: date
    complemento: int
    qtd_contratos: int
    saldo_total: Decimal
    segmentos: Sequence[Segmento]  # ordenados por quantidade, todos os do resumo
    contratos: Sequence[ContratoResumo]  # ordenados por saldo, todos os do resumo


def reais(valor: Decimal | str | int | float) -> str:
    """`Decimal('84210.55')` → `R$ 84.210,55`."""
    quantia = Decimal(str(valor)).quantize(Decimal("0.01"))
    sinal = "-" if quantia < 0 else ""
    inteiro, centavos = f"{abs(quantia):.2f}".split(".")
    milhares = f"{int(inteiro):,}".replace(",", ".")
    return f"{sinal}R$ {milhares},{centavos}"


def _quando(momento: datetime | str | None) -> str:
    if momento is None:
        return "—"
    if isinstance(momento, str):
        momento = datetime.fromisoformat(momento.replace("Z", "+00:00"))
    return momento.astimezone(FUSO).strftime("%d/%m/%Y %H:%M")


def _janela(inicio: datetime | str | None, fim: datetime | str | None) -> str:
    if inicio is None or fim is None:
        return "—"
    de, ate = _quando(inicio), _quando(fim)
    # Mesmo dia: só a hora no fim ("05/01/2026 14:42 a 15:01").
    if de[:10] == ate[:10]:
        ate = ate[11:]
    return f"{de} a {ate}"


def entidade_exibida(entidade_tipo: str, entidade_id: str) -> str:
    """CPF já chega mascarado do processamento; o dispositivo sai abreviado (8 caracteres)."""
    if entidade_tipo == "dispositivo":
        return f"{entidade_id[:8]}…"
    if _CPF_EM_CLARO.search(entidade_id) or re.search(r"\d{11}", entidade_id):
        raise MensagemInvalida("entidade com CPF em claro")
    return entidade_id


def escapar(valor: Any) -> str:
    """Texto que o Discord mostra como está: sem isso, `***.` da máscara do CPF vira negrito.

    Vai só na mensagem. O valor guardado no serving e o que a API devolve não mudam.
    """
    return _FORMATACAO.sub(r"\\\g<0>", str(valor))


def _metricas(metricas: Mapping[str, Any]) -> str:
    if not metricas:
        return "—"
    return "\n".join(f"{escapar(chave)}: {escapar(valor)}"
                     for chave, valor in sorted(metricas.items()))


def _cortar(texto: str, limite: int) -> str:
    """Corta o texto já escapado, porque as barras contam no limite do Discord."""
    if len(texto) <= limite:
        return texto
    corte = texto[: limite - 1]
    barras = len(corte) - len(corte.rstrip("\\"))
    if barras % 2:  # a última barra perdeu o caractere que escapava
        corte = corte[:-1]
    return corte + "…"


def _com_resto(linhas: list[str], total: int) -> str:
    resto = total - len(linhas)
    if resto > 0:
        linhas = [*linhas, f"e mais {resto}"]
    return "\n".join(linhas) if linhas else "—"


def _corpo(embed: dict[str, Any]) -> dict[str, Any]:
    corpo = {"username": USUARIO, "allowed_mentions": {"parse": []}, "embeds": [embed]}
    conferir_limites(corpo)
    return corpo


def corpo_alerta(alerta: Mapping[str, Any]) -> dict[str, Any]:
    """Mensagem de um alerta de rajada ou de concentração (uma linha de `serving.alerta`)."""
    tipo, severidade = alerta["tipo"], alerta["severidade"]
    entidade = entidade_exibida(alerta["entidade_tipo"], str(alerta["entidade_id"]))
    embed = {
        "title": _cortar(f"{TITULOS.get(tipo) or escapar(tipo)} · {severidade}", LIMITE_TITULO),
        "description": _cortar(escapar(alerta["descricao"]), LIMITE_DESCRICAO),
        "color": CORES.get(severidade, CORES["INFO"]),
        "fields": [
            {"name": "Entidade", "value": f"{alerta['entidade_tipo']} {escapar(entidade)}",
             "inline": True},
            {"name": "Janela",
             "value": _janela(alerta.get("janela_inicio"), alerta.get("janela_fim")),
             "inline": True},
            {"name": "Métricas",
             "value": _cortar(_metricas(alerta.get("metricas") or {}), LIMITE_VALOR_CAMPO)},
            {"name": "Detectado em", "value": _quando(alerta["detectado_em"])},
        ],
        "footer": {"text": f"alerta {alerta['alerta_id']} · {alerta['versao_regra']}"},
    }
    return _corpo(embed)


def corpo_resumo(resumo: Resumo) -> dict[str, Any]:
    """Resumo de um fechamento: quantidade, saldo, segmentos e maiores saldos."""
    titulo = f"{TITULOS['FAIXA_ATRASO']} · {resumo.data_referencia.strftime('%d/%m/%Y')}"
    if resumo.complemento > 0:
        titulo += f" (complemento {resumo.complemento})"
    segmentos = [f"{escapar(s.modalidade)}/{escapar(s.uf)}: {s.qtd}"
                 for s in resumo.segmentos[:MAX_SEGMENTOS]]
    contratos = [f"contrato {escapar(c.contrato_id)}: {reais(c.saldo)}"
                 for c in resumo.contratos[:MAX_CONTRATOS]]
    plural = "contrato" if resumo.qtd_contratos == 1 else "contratos"
    embed = {
        "title": _cortar(titulo, LIMITE_TITULO),
        "description": (f"{resumo.qtd_contratos} {plural} · saldo devedor de "
                        f"{reais(resumo.saldo_total)}"),
        "color": CORES["CRITICO"],
        "fields": [
            {"name": "Segmentos",
             "value": _cortar(_com_resto(segmentos, len(resumo.segmentos)), LIMITE_VALOR_CAMPO)},
            {"name": "Maiores saldos",
             "value": _cortar(_com_resto(contratos, len(resumo.contratos)), LIMITE_VALOR_CAMPO)},
        ],
        "footer": {"text": f"resumo {resumo.resumo_id} · complemento {resumo.complemento}"},
    }
    return _corpo(embed)


def _textos(embed: Mapping[str, Any]) -> list[str]:
    textos = [embed.get("title", ""), embed.get("description", ""),
              embed.get("footer", {}).get("text", "")]
    for campo in embed.get("fields", []):
        textos += [campo["name"], campo["value"]]
    return textos


def conferir_limites(corpo: Mapping[str, Any]) -> None:
    for embed in corpo.get("embeds", []):
        if len(embed.get("title", "")) > LIMITE_TITULO:
            raise MensagemInvalida("título acima de 256 caracteres")
        if len(embed.get("description", "")) > LIMITE_DESCRICAO:
            raise MensagemInvalida("descrição acima de 4.096 caracteres")
        campos = embed.get("fields", [])
        if len(campos) > LIMITE_CAMPOS:
            raise MensagemInvalida("mais de 25 campos")
        for campo in campos:
            if len(campo["name"]) > LIMITE_NOME_CAMPO:
                raise MensagemInvalida("nome de campo acima de 256 caracteres")
            if len(campo["value"]) > LIMITE_VALOR_CAMPO:
                raise MensagemInvalida("valor de campo acima de 1.024 caracteres")
        if len(embed.get("footer", {}).get("text", "")) > LIMITE_RODAPE:
            raise MensagemInvalida("rodapé acima de 2.048 caracteres")
        textos = _textos(embed)
        if sum(len(t) for t in textos) > LIMITE_TOTAL:
            raise MensagemInvalida("mensagem acima de 6.000 caracteres")
        for texto in textos:
            if _WEBHOOK.search(texto):
                raise MensagemInvalida("a mensagem não pode trazer a URL do webhook")
