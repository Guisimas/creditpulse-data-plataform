"""Latência ponta a ponta commit → serving com um relógio só.

Uso: python -m flink.latencia [--duracao-min 120] [--intervalo-s 5] [--saida ARQUIVO]

Duas séries, os dois instantes vindos do mesmo servidor Postgres:
- **mudanças de contrato**: `core.contrato.atualizado_em` (gatilho da V003) contra o
  `atualizado_em` de `serving.posicao_contrato` quando o saldo e o status do serving já refletem a
  mudança (pareamento por `contrato_id` e versão de saldo e status);
- **fechamentos**: `core.calendario_operacional.fechado_em` do dia `D` contra o `atualizado_em` de
  cada contrato cuja posição passou a ter `data_referencia = D`.

O SLO vale para a série junta: p95 < 15 s com pelo menos 1.000 amostras. Relatório JSON em
`stdout` (e em `--saida`); saída 0 só se `ok`.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

from connect.latencia import percentil
from flink.log_json import Log

META_P95_MS = 15_000  # meta revista de 10 s para 15 s (ADR 012, decisão 20)
MIN_AMOSTRAS = 1_000
PRAZO_S = 120.0

log = Log("flink")


@dataclass
class Mudanca:
    contrato_id: int
    saldo: Decimal
    status: str
    origem: datetime


@dataclass
class Medicao:
    # contrato_id → última mudança ainda sem par
    pendentes: dict[int, Mudanca] = field(default_factory=dict)
    substituidas: int = 0
    contrato_ms: list[float] = field(default_factory=list)
    # dia fechado → fechado_em; (dia, contrato_id) já amostrados
    fechamentos: dict[date, datetime] = field(default_factory=dict)
    vistos: set[tuple[date, int]] = field(default_factory=set)
    fechamento_ms: list[float] = field(default_factory=list)
    dias_sem_par: set[date] = field(default_factory=set)


def registrar_mudancas(m: Medicao, linhas: list[tuple[int, Decimal, str, datetime]]) -> None:
    """Mudanças novas do `oltp`; uma mais recente do mesmo contrato substitui a pendente."""
    for contrato_id, saldo, status, origem in linhas:
        if contrato_id in m.pendentes:
            m.substituidas += 1
        m.pendentes[contrato_id] = Mudanca(contrato_id, saldo, status, origem)


def parear_mudancas(m: Medicao, serving: list[tuple[int, Decimal, str, datetime]]) -> int:
    """Pareia as pendentes cujo saldo e status já chegaram ao serving; devolve quantas."""
    pareadas = 0
    for contrato_id, saldo, status, chegada in serving:
        pendente = m.pendentes.get(contrato_id)
        if pendente is None or chegada < pendente.origem:
            continue
        if pendente.saldo == saldo and pendente.status == status:
            m.contrato_ms.append((chegada - pendente.origem).total_seconds() * 1000)
            del m.pendentes[contrato_id]
            pareadas += 1
    return pareadas


def registrar_fechamento_amostras(
    m: Medicao, dia: date, linhas: list[tuple[int, datetime]]
) -> None:
    """Contratos que passaram a ter `data_referencia = dia`: uma amostra por contrato e dia."""
    fechado_em = m.fechamentos[dia]
    for contrato_id, chegada in linhas:
        chave = (dia, contrato_id)
        if chave in m.vistos or chegada < fechado_em:
            continue
        m.vistos.add(chave)
        m.fechamento_ms.append((chegada - fechado_em).total_seconds() * 1000)


def resumo(valores: list[float]) -> dict[str, Any]:
    def ms(v: float | None) -> float | None:
        return None if v is None else round(v, 1)

    return {"amostras": len(valores), "p50_ms": ms(percentil(valores, 50)),
            "p95_ms": ms(percentil(valores, 95)), "p99_ms": ms(percentil(valores, 99))}


def relatorio(m: Medicao, inicio: datetime, fim: datetime, intervalo_s: float,
              agora: datetime) -> dict[str, Any]:
    juntas = m.contrato_ms + m.fechamento_ms
    sem_par = sum(1 for p in m.pendentes.values() if (agora - p.origem).total_seconds() > PRAZO_S)
    total = resumo(juntas)
    ok = (total["p95_ms"] is not None and total["p95_ms"] < META_P95_MS
          and total["amostras"] >= MIN_AMOSTRAS)
    return {
        "inicio": inicio.isoformat(timespec="seconds"),
        "fim": fim.isoformat(timespec="seconds"),
        "duracao_s": round((fim - inicio).total_seconds(), 1),
        "intervalo_s": intervalo_s,
        "mudancas_contrato": {**resumo(m.contrato_ms), "substituidas": m.substituidas},
        "fechamentos": {**resumo(m.fechamento_ms), "dias": len(m.fechamentos)},
        "total": total,
        "sem_par": sem_par,
        "meta_p95_ms": META_P95_MS,
        "min_amostras": MIN_AMOSTRAS,
        "ok": ok,
    }


# ------------------------------------------------------------------ amostragem


class Amostrador:
    """Uma leitura dos dois bancos por `passo`; usado por este comando e pelo `monitor-saude`."""

    def __init__(self, oltp: Any, inicio: datetime) -> None:
        self.medicao = Medicao()
        self.inicio = inicio
        self.ultimo_oltp = oltp.execute("SELECT now()").fetchone()[0]

    def passo(self, oltp: Any, serving: Any) -> None:
        m = self.medicao
        novas = oltp.execute(
            "SELECT contrato_id, saldo_devedor, status, atualizado_em FROM core.contrato "
            "WHERE atualizado_em > %s ORDER BY atualizado_em", (self.ultimo_oltp,)).fetchall()
        if novas:
            self.ultimo_oltp = novas[-1][3]
            registrar_mudancas(m, novas)
        if m.pendentes:
            parear_mudancas(m, serving.execute(
                "SELECT contrato_id, saldo_devedor, status, atualizado_em "
                "FROM serving.posicao_contrato WHERE contrato_id = ANY(%s)",
                (list(m.pendentes),)).fetchall())
        for dia, fechado_em in oltp.execute(
                "SELECT data_referencia, fechado_em FROM core.calendario_operacional "
                "WHERE fechado_em >= %s", (self.inicio,)):
            m.fechamentos.setdefault(dia, fechado_em)
        for dia in sorted(m.fechamentos)[-2:]:
            registrar_fechamento_amostras(m, dia, serving.execute(
                "SELECT contrato_id, atualizado_em FROM serving.posicao_contrato "
                "WHERE data_referencia = %s AND status = 'ativo'", (dia,)).fetchall())


class JanelaMovel:
    """As amostras dos últimos `segundos`, para uma medição que nunca termina."""

    def __init__(self, segundos: float, relogio: Callable[[], float] = time.monotonic) -> None:
        self.segundos = segundos
        self._relogio = relogio
        self._amostras: deque[tuple[float, float]] = deque()

    def recolher(self, m: Medicao, agora: datetime) -> None:
        """Passa as amostras novas para a janela e solta o que a medição não usa mais."""
        instante = self._relogio()
        self._amostras.extend((instante, v) for v in m.contrato_ms + m.fechamento_ms)
        m.contrato_ms.clear()
        m.fechamento_ms.clear()
        m.pendentes = {c: p for c, p in m.pendentes.items()
                       if agora - p.origem <= timedelta(seconds=PRAZO_S)}
        recentes = set(sorted(m.fechamentos)[-2:])
        m.vistos = {par for par in m.vistos if par[0] in recentes}

    def valores(self) -> list[float]:
        limite = self._relogio() - self.segundos
        while self._amostras and self._amostras[0][0] < limite:
            self._amostras.popleft()
        return [v for _, v in self._amostras]


def amostrar(dsn_oltp: str, dsn_serving: str, duracao_s: float, intervalo_s: float) -> dict:
    import psycopg

    inicio = datetime.now(UTC)
    with psycopg.connect(dsn_oltp, autocommit=True) as oltp, \
            psycopg.connect(dsn_serving, autocommit=True) as serving:
        amostrador = Amostrador(oltp, inicio)
        limite = time.monotonic() + duracao_s
        while time.monotonic() < limite:
            amostrador.passo(oltp, serving)
            time.sleep(intervalo_s)
    fim = datetime.now(UTC)
    return relatorio(amostrador.medicao, inicio, fim, intervalo_s, fim)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m flink.latencia")
    parser.add_argument("--duracao-min", type=float, default=120)
    parser.add_argument("--intervalo-s", type=float, default=5)
    parser.add_argument("--saida", type=Path)
    args = parser.parse_args(argv)
    from db.conexao import PreCondicao, dsn_admin_serving, dsn_debezium

    try:
        dados = amostrar(dsn_debezium(), dsn_admin_serving(), args.duracao_min * 60,
                         args.intervalo_s)
    except PreCondicao as erro:
        log.erro("pre_condicao", str(erro))
        return 2
    texto = json.dumps(dados, indent=2, ensure_ascii=False)
    if args.saida:
        args.saida.parent.mkdir(parents=True, exist_ok=True)
        args.saida.write_text(texto + "\n", encoding="utf-8")
    print(texto)
    log.info("latencia_medida", ok=dados["ok"], p95_ms=dados["total"]["p95_ms"],
             amostras=dados["total"]["amostras"])
    return 0 if dados["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
