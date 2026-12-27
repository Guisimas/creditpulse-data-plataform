"""Separação dos alertas e montagem dos resumos de fechamento.

`VELOCITY_CHECK` e `CONCENTRACAO` saem assim que lidos. `FAIXA_ATRASO` entra num buffer por
`data_referencia` (das `metricas` do alerta) e sai como um resumo quando acontece o primeiro destes:

1. chega um `FAIXA_ATRASO` de uma `data_referencia` posterior;
2. passam `silencio_s` sem `FAIXA_ATRASO` novo daquele dia;
3. o buffer chega a `max_alertas`.

O offset que pode ser confirmado em cada partição fica sempre antes do alerta mais antigo ainda em
buffer: um reinício relê e remonta o buffer, sem perder nada. O id do evento de resumo é um UUID v5
da data e dos `alerta_id`s ordenados, estável para o mesmo conteúdo.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any

from alert_relay.log_json import Log

INDIVIDUAIS = ("VELOCITY_CHECK", "CONCENTRACAO")
NAMESPACE_EVENTO = uuid.UUID("2d9e4c61-8b3f-5a07-b1c4-7f60e2a9d853")

log = Log()


@dataclass(frozen=True)
class Lido:
    """Um alerta lido do tópico, com a posição de onde veio."""

    valor: Mapping[str, Any]
    particao: int
    offset: int

    @property
    def alerta_id(self) -> str:
        return str(self.valor["alerta_id"])

    @property
    def tipo(self) -> str:
        return str(self.valor["tipo"])


@dataclass(frozen=True)
class EventoAlerta:
    lido: Lido


@dataclass(frozen=True)
class EventoResumo:
    data_referencia: date
    alerta_ids: tuple[str, ...]
    detectado_em: datetime
    motivo: str  # dia_posterior, silencio ou tamanho
    lidos: tuple[Lido, ...] = field(default=(), compare=False, repr=False)

    @property
    def id(self) -> str:
        conteudo = self.data_referencia.isoformat() + ":" + ",".join(sorted(self.alerta_ids))
        return str(uuid.uuid5(NAMESPACE_EVENTO, conteudo))


Evento = EventoAlerta | EventoResumo


def lidos_de(evento: Evento) -> tuple[Lido, ...]:
    return (evento.lido,) if isinstance(evento, EventoAlerta) else evento.lidos


@dataclass
class _Dia:
    data_referencia: date
    lidos: list[Lido] = field(default_factory=list)
    ultimo_em: float = 0.0
    primeiro_em: float = 0.0


def data_referencia(valor: Mapping[str, Any]) -> date:
    metricas = valor.get("metricas") or {}
    if "data_referencia" in metricas:
        return date.fromisoformat(str(metricas["data_referencia"]))
    detectado = valor["detectado_em"]
    return detectado.date() if isinstance(detectado, datetime) else date.fromisoformat(
        str(detectado)[:10])


class Buffer:
    def __init__(self, silencio_s: float = 6, max_alertas: int = 500) -> None:
        self.silencio_s = silencio_s
        self.max_alertas = max_alertas
        self._dias: dict[date, _Dia] = {}
        self._proximo: dict[int, int] = {}  # por partição: offset seguinte ao último lido

    # ------------------------------------------------------------ entrada

    def receber(self, lido: Lido, agora: float) -> list[Evento]:
        """Registra um alerta lido; devolve o que já pode ser publicado, na ordem."""
        self._proximo[lido.particao] = max(self._proximo.get(lido.particao, 0), lido.offset + 1)
        log.info("alerta_lido", alerta_id=lido.alerta_id, tipo=lido.tipo,
                 particao=lido.particao, offset=lido.offset)
        if lido.tipo in INDIVIDUAIS:
            return [EventoAlerta(lido)]
        if lido.tipo != "FAIXA_ATRASO":
            log.aviso("tipo_desconhecido", "alerta de tipo desconhecido ignorado",
                      alerta_id=lido.alerta_id, tipo=lido.tipo)
            return []
        dia = data_referencia(lido.valor)
        saida: list[Evento] = [self._fechar(d, "dia_posterior") for d in sorted(self._dias)
                               if d < dia]
        atual = self._dias.get(dia)
        if atual is None:
            atual = self._dias[dia] = _Dia(dia, primeiro_em=agora)
        if all(item.alerta_id != lido.alerta_id for item in atual.lidos):
            atual.lidos.append(lido)
        atual.ultimo_em = agora
        log.info("alerta_em_buffer", alerta_id=lido.alerta_id, data_referencia=dia.isoformat(),
                 qtd_buffer=len(atual.lidos))
        if len(atual.lidos) >= self.max_alertas:
            saida.append(self._fechar(dia, "tamanho"))
        return saida

    def vencidos(self, agora: float) -> list[Evento]:
        """Resumos cujo dia ficou `silencio_s` sem alerta novo."""
        return [self._fechar(d, "silencio") for d in sorted(self._dias)
                if agora - self._dias[d].ultimo_em >= self.silencio_s]

    # ------------------------------------------------------------ estado

    def _fechar(self, dia: date, motivo: str) -> EventoResumo:
        atual = self._dias.pop(dia)
        ids = tuple(item.alerta_id for item in atual.lidos)
        detectado = max(_momento(item.valor["detectado_em"]) for item in atual.lidos)
        evento = EventoResumo(dia, ids, detectado, motivo, tuple(atual.lidos))
        log.info("resumo_montado", data_referencia=dia.isoformat(), qtd=len(ids),
                 alerta_ids=list(ids), motivo=motivo, evento_id=evento.id)
        return evento

    def confirmaveis(self, pendentes: Sequence[Lido] = ()) -> dict[int, int]:
        """Offset a confirmar por partição: o seguinte ao último lido, mas nunca além do alerta
        mais antigo ainda em buffer (nem dos `pendentes`, ainda não publicados)."""
        limites = dict(self._proximo)
        for item in [*pendentes, *(x for d in self._dias.values() for x in d.lidos)]:
            limites[item.particao] = min(limites.get(item.particao, item.offset), item.offset)
        return limites

    @property
    def qtd(self) -> int:
        return sum(len(d.lidos) for d in self._dias.values())

    def idade_s(self, agora: float) -> float:
        return max((agora - d.primeiro_em for d in self._dias.values()), default=0.0)

    def dias(self) -> list[date]:
        return sorted(self._dias)

    def esquecer_particoes(self, particoes: Sequence[int]) -> None:
        """Partições revogadas: o próximo dono relê a partir do último offset confirmado."""
        for particao in particoes:
            self._proximo.pop(particao, None)
        for dia in list(self._dias):
            self._dias[dia].lidos = [x for x in self._dias[dia].lidos
                                     if x.particao not in particoes]
            if not self._dias[dia].lidos:
                del self._dias[dia]


def _momento(valor: Any) -> datetime:
    if isinstance(valor, datetime):
        return valor
    return datetime.fromisoformat(str(valor).replace("Z", "+00:00"))
