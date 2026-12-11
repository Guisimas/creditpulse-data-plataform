"""Inventário dos recursos de teste (data model: Recurso de teste).

`spikes/resultados/recursos.json` guarda nome, tipo, criado_em, removido_em e custo_usd de cada
recurso, mais os eventos de infraestrutura (falhas de criação e remoção) que vão para o ADR.
"""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path
from typing import Any

from spikes.config import RESULTADOS, agora, gravar_json, iso, ler_iso, ler_json

SERVIDOR = "azurerm_postgresql_flexible_server"
VIDA_MAXIMA_SERVIDOR = timedelta(hours=8)


def _arquivo(diretorio: Path | None) -> Path:
    return (diretorio or RESULTADOS) / "recursos.json"


def carregar(diretorio: Path | None = None) -> dict[str, Any]:
    return ler_json(_arquivo(diretorio), {"regiao": None, "recursos": [], "eventos": []})


def _salvar(dados: dict[str, Any], diretorio: Path | None) -> None:
    gravar_json(_arquivo(diretorio), dados)


def _ativo(dados: dict[str, Any], nome: str) -> dict[str, Any] | None:
    for recurso in dados["recursos"]:
        if recurso["nome"] == nome and not recurso.get("removido_em"):
            return recurso
    return None


def sincronizar(
    atuais: list[dict[str, str]], regiao: str | None = None, diretorio: Path | None = None
) -> dict[str, Any]:
    """Registra criação dos recursos novos e remoção dos que saíram do state do Terraform."""
    dados = carregar(diretorio)
    momento = iso(agora())
    if regiao:
        dados["regiao"] = regiao
    nomes = {r["nome"] for r in atuais}
    for recurso in atuais:
        if not _ativo(dados, recurso["nome"]):
            dados["recursos"].append(
                {
                    "nome": recurso["nome"],
                    "tipo": recurso["tipo"],
                    "origem": "terraform",
                    "criado_em": momento,
                    "removido_em": None,
                    "custo_usd": None,
                }
            )
    for recurso in dados["recursos"]:
        if (
            recurso.get("origem") == "terraform"
            and not recurso.get("removido_em")
            and recurso["nome"] not in nomes
        ):
            recurso["removido_em"] = momento
    _salvar(dados, diretorio)
    return dados


def registrar_externo(
    nome: str, tipo: str, *, removido: bool = False, diretorio: Path | None = None
) -> None:
    """Recursos fora do Terraform: secret scope, notebooks e valores do .env."""
    dados = carregar(diretorio)
    ativo = _ativo(dados, nome)
    if removido and ativo:
        ativo["removido_em"] = iso(agora())
    elif not removido and not ativo:
        dados["recursos"].append(
            {
                "nome": nome,
                "tipo": tipo,
                "origem": "externo",
                "criado_em": iso(agora()),
                "removido_em": None,
                "custo_usd": None,
            }
        )
    _salvar(dados, diretorio)


def registrar_evento(tipo: str, detalhe: str, diretorio: Path | None = None) -> None:
    dados = carregar(diretorio)
    dados["eventos"].append({"momento": iso(agora()), "tipo": tipo, "detalhe": detalhe})
    _salvar(dados, diretorio)


def ativos(diretorio: Path | None = None) -> list[dict[str, Any]]:
    return [r for r in carregar(diretorio)["recursos"] if not r.get("removido_em")]


def vida_do_servidor(diretorio: Path | None = None) -> timedelta:
    """Tempo de existência somado de todos os servidores de banco criados na fase (FR-007)."""
    total = timedelta()
    for recurso in carregar(diretorio)["recursos"]:
        if recurso["tipo"] != SERVIDOR:
            continue
        fim = ler_iso(recurso["removido_em"]) if recurso.get("removido_em") else agora()
        total += fim - ler_iso(recurso["criado_em"])
    return total
