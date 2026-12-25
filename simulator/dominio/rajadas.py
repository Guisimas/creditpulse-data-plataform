"""Agenda das rajadas e da concentração regional."""

from __future__ import annotations

import calendar
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, timedelta
from functools import lru_cache
from typing import Any

from simulator.aleatorio import gerador

PARTICIPACAO_UF = {"BA": 0.07}  # participação aproximada da UF de concentração no padrão


@dataclass(frozen=True)
class Rajada:
    indice: int  # posição no dia, para derivar o gerador
    tipo: str  # "cpf" ou "dispositivo"
    propostas: int
    janela_minutos: int


@lru_cache(maxsize=64)
def _agenda_do_mes(
    semente: int, ano: int, mes: int, por_mes: int, tipos: tuple[str, ...],
    minimo: int, maximo: int, janela: int,
) -> dict[date, tuple[Rajada, ...]]:
    rng = gerador(semente, "agenda_rajadas", ano, mes)
    dias_no_mes = calendar.monthrange(ano, mes)[1]
    agenda: dict[date, list[Rajada]] = {}
    for i in range(por_mes):
        dia = date(ano, mes, rng.randint(1, dias_no_mes))
        lista = agenda.setdefault(dia, [])
        # Tipos alternados: os dois aparecem todo mês.
        lista.append(Rajada(len(lista), tipos[i % len(tipos)], rng.randint(minimo, maximo), janela))
    return {dia: tuple(lista) for dia, lista in agenda.items()}


def rajadas_do_dia(cfg: Mapping[str, Any], dia: date) -> tuple[Rajada, ...]:
    r = cfg["rajadas"]
    agenda = _agenda_do_mes(
        cfg["semente"], dia.year, dia.month, r["por_mes"], tuple(r["tipos"]),
        r["propostas"][0], r["propostas"][1], r["janela_minutos_simulados"],
    )
    return agenda.get(dia, ())


def periodo_concentracao(cfg: Mapping[str, Any], dia: date) -> Mapping[str, Any] | None:
    """A concentração ativa no dia: a do histórico ou a do período ao vivo (FR-017a)."""
    c = cfg["concentracao"]
    if c["inicio"] <= dia <= c["fim"]:
        return c
    cv = cfg.get("concentracao_ao_vivo")
    if cv is not None:
        from simulator.configuracao import fim_do_historico

        fim = fim_do_historico(cfg)
        if fim + timedelta(days=cv["inicio_dia"]) <= dia <= fim + timedelta(days=cv["fim_dia"]):
            return cv
    return None


def extras_concentracao(cfg: Mapping[str, Any], dia: date, base_por_dia: float) -> int:
    """Propostas extras da modalidade na UF dentro da janela: (multiplicador - 1) × o normal."""
    c = periodo_concentracao(cfg, dia)
    if c is None:
        return 0
    normal = base_por_dia * cfg["produtos"][c["modalidade"]]["peso"]
    normal *= PARTICIPACAO_UF.get(c["uf"], 0.04)
    return max(1, round(normal * (c["multiplicador"] - 1)))
