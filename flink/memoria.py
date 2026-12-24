"""Pico de memória da stack local.

Uso: `python -m flink.memoria [--duracao-min 120] [--intervalo-s 10] [--saida caminho.json]`
(`make memoria`).

Amostra `docker stats --no-stream` a cada intervalo e guarda o pico de cada contêiner, o pico da
soma (numa mesma amostra) e a soma dos limites. O critério de aceite é a soma dos limites ≤ 8 GiB e
o pico da soma abaixo dela. Saída: 0 dentro do teto, 1 acima, 2 sem contêineres.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import time
from collections.abc import Callable, Iterable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from flink.log_json import Log

RAIZ = Path(__file__).resolve().parent.parent
SAIDA = RAIZ / "docs" / "evidencias" / "fase-3" / "memoria.json"
TETO_MIB = 8 * 1024
UNIDADES = {"b": 1 / 1024 ** 2, "kib": 1 / 1024, "kb": 1000 / 1024 ** 2, "mib": 1.0,
            "mb": 1000 ** 2 / 1024 ** 2, "gib": 1024.0, "gb": 1000 ** 3 / 1024 ** 2,
            "tib": 1024.0 ** 2}
_VALOR = re.compile(r"^\s*([0-9.]+)\s*([a-zA-Z]+)\s*$")

log = Log()


def mib(texto: str) -> float:
    """`512MiB`, `1.5GiB`, `800kB` → MiB."""
    achado = _VALOR.match(texto)
    if not achado:
        raise ValueError(f"memória ilegível: {texto!r}")
    numero, unidade = achado.groups()
    return float(numero) * UNIDADES[unidade.lower()]


def ler_amostra(linhas: Iterable[str]) -> dict[str, tuple[float, float]]:
    """`docker stats --format '{{json .}}'` → `contêiner → (uso, limite)` em MiB."""
    amostra: dict[str, tuple[float, float]] = {}
    for linha in linhas:
        if not linha.strip():
            continue
        dado = json.loads(linha)
        uso, limite = (p.strip() for p in dado["MemUsage"].split("/"))
        amostra[dado["Name"]] = (mib(uso), mib(limite))
    return amostra


class Pico:
    def __init__(self) -> None:
        self.por_conteiner: dict[str, float] = {}
        self.limites: dict[str, float] = {}
        self.soma = 0.0
        self.amostras = 0

    def registrar(self, amostra: Mapping[str, tuple[float, float]]) -> None:
        if not amostra:
            return
        self.amostras += 1
        for nome, (uso, limite) in amostra.items():
            self.por_conteiner[nome] = max(self.por_conteiner.get(nome, 0.0), uso)
            self.limites[nome] = limite
        self.soma = max(self.soma, sum(uso for uso, _ in amostra.values()))

    def relatorio(self, duracao_min: float) -> dict[str, Any]:
        soma_limites = sum(self.limites.values())
        return {
            "momento": datetime.now(UTC).isoformat(timespec="seconds"),
            "duracao_min": duracao_min,
            "amostras": self.amostras,
            "pico_por_conteiner_mib": {n: round(v, 1)
                                       for n, v in sorted(self.por_conteiner.items())},
            "limite_por_conteiner_mib": {n: round(v, 1) for n, v in sorted(self.limites.items())},
            "pico_soma_mib": round(self.soma, 1),
            "soma_limites_mib": round(soma_limites, 1),
            "teto_mib": TETO_MIB,
            "ok": self.amostras > 0 and soma_limites <= TETO_MIB and self.soma < soma_limites,
        }


def docker_stats() -> dict[str, tuple[float, float]]:
    saida = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{json .}}"],
                           capture_output=True, text=True, check=True, timeout=60).stdout
    return ler_amostra(saida.splitlines())


def medir(duracao_min: float, intervalo_s: float,
          amostrar: Callable[[], Mapping[str, tuple[float, float]]] = docker_stats,
          dormir: Callable[[float], None] = time.sleep,
          relogio: Callable[[], float] = time.monotonic) -> Pico:
    pico = Pico()
    fim = relogio() + duracao_min * 60
    while True:
        pico.registrar(amostrar())
        if relogio() + intervalo_s > fim:
            return pico
        dormir(intervalo_s)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m flink.memoria")
    parser.add_argument("--duracao-min", type=float, default=120)
    parser.add_argument("--intervalo-s", type=float, default=10)
    parser.add_argument("--saida", type=Path, default=SAIDA)
    args = parser.parse_args(argv)
    pico = medir(args.duracao_min, args.intervalo_s)
    if pico.amostras == 0:
        log.erro("sem_conteineres", "nenhum contêiner rodando: suba a stack (make streaming-up)")
        return 2
    relatorio = pico.relatorio(args.duracao_min)
    args.saida.parent.mkdir(parents=True, exist_ok=True)
    args.saida.write_text(json.dumps(relatorio, indent=2, ensure_ascii=False) + "\n",
                          encoding="utf-8")
    log.info("memoria_medida", pico_soma_mib=relatorio["pico_soma_mib"],
             soma_limites_mib=relatorio["soma_limites_mib"], ok=relatorio["ok"])
    return 0 if relatorio["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
