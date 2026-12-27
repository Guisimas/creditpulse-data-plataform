"""Leitura do `config.toml` do relay."""

from __future__ import annotations

import tomllib
from dataclasses import dataclass
from pathlib import Path

CAMINHO = Path(__file__).resolve().parent / "config.toml"


@dataclass(frozen=True)
class Config:
    topico: str = "credito.alerta.v1"
    grupo: str = "alert-relay"
    espera_topico_s: float = 300
    silencio_s: float = 6
    max_alertas: int = 500
    espera_inicial_s: float = 1
    espera_max_s: float = 30
    janela_saude_s: float = 60
    atraso_intervalo_s: float = 15


def carregar(caminho: Path = CAMINHO) -> Config:
    dados = tomllib.loads(caminho.read_text(encoding="utf-8"))
    kafka, resumo = dados.get("kafka", {}), dados.get("resumo", {})
    publicacao, saude = dados.get("publicacao", {}), dados.get("saude", {})
    padrao = Config()
    return Config(
        topico=kafka.get("topico", padrao.topico),
        grupo=kafka.get("grupo", padrao.grupo),
        espera_topico_s=float(kafka.get("espera_topico_s", padrao.espera_topico_s)),
        silencio_s=float(resumo.get("silencio_s", padrao.silencio_s)),
        max_alertas=int(resumo.get("max_alertas", padrao.max_alertas)),
        espera_inicial_s=float(publicacao.get("espera_inicial_s", padrao.espera_inicial_s)),
        espera_max_s=float(publicacao.get("espera_max_s", padrao.espera_max_s)),
        janela_saude_s=float(saude.get("janela_s", padrao.janela_saude_s)),
        atraso_intervalo_s=float(saude.get("atraso_intervalo_s", padrao.atraso_intervalo_s)),
    )
