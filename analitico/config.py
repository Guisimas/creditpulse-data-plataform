"""Parâmetros do caminho analítico (`databricks/config/carga.toml`)."""

from __future__ import annotations

import tomllib
from dataclasses import dataclass
from pathlib import Path

# No wheel dos jobs, o arquivo vai junto do pacote; no repositório, fica em `databricks/config/`.
_NO_PACOTE = Path(__file__).resolve().parent / "carga.toml"
CAMINHO_PADRAO = (_NO_PACOTE if _NO_PACOTE.exists()
                  else Path(__file__).resolve().parents[1] / "databricks" / "config" / "carga.toml")


class ConfigInvalida(ValueError):
    pass


@dataclass(frozen=True)
class Config:
    min_contratos_safra: int = 30
    cortes_risco: tuple[float, float] = (0.05, 0.20)
    horizonte_meses: int = 12
    fracao_datas_treino: float = 0.6
    semente: int = 20261229
    prazo_minutos: int = 60
    dias_baixa_prejuizo: int = 180


def ler(caminho: str | Path | None = None) -> Config:
    dados = tomllib.loads(Path(caminho or CAMINHO_PADRAO).read_text(encoding="utf-8"))
    desconhecidas = set(dados) - set(Config.__dataclass_fields__)
    if desconhecidas:
        raise ConfigInvalida(f"chaves desconhecidas: {', '.join(sorted(desconhecidas))}")
    cortes = tuple(float(c) for c in dados.get("cortes_risco", Config.cortes_risco))
    if len(cortes) != 2 or not 0 < cortes[0] < cortes[1] < 1:
        raise ConfigInvalida("cortes_risco precisa de dois valores crescentes entre 0 e 1")
    if int(dados.get("min_contratos_safra", Config.min_contratos_safra)) < 1:
        raise ConfigInvalida("min_contratos_safra precisa ser pelo menos 1")
    fracao = float(dados.get("fracao_datas_treino", Config.fracao_datas_treino))
    if not 0 < fracao < 1:
        raise ConfigInvalida("fracao_datas_treino precisa estar entre 0 e 1")
    return Config(**{**dados, "cortes_risco": cortes, "fracao_datas_treino": fracao})
