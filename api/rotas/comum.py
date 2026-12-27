"""Peças comuns às rotas: acesso ao banco, conversão de valores e PD do dia."""

from __future__ import annotations

from collections.abc import Iterable
from decimal import Decimal
from typing import Any

from fastapi import Request

from api.banco import Banco
from api.modelos import ErroResposta

ERROS: dict[int | str, dict[str, Any]] = {
    401: {"model": ErroResposta, "description": "Chave ausente ou inválida"},
    422: {"model": ErroResposta, "description": "Parâmetro fora do domínio"},
    503: {"model": ErroResposta, "description": "Banco serving indisponível"},
}
NAO_ENCONTRADO = {"model": ErroResposta}


def banco(request: Request) -> Banco:
    return request.app.state.banco


def texto(valor: Any) -> str | None:
    """Decimal exato como texto (`Decimal('1200.00')` → `"1200.00"`)."""
    return None if valor is None else str(valor)


async def pd_do_dia(db: Banco, contratos: Iterable[int]) -> dict[int, dict[str, Any]]:
    """A nota de PD mais recente de cada contrato; quem não tem nota fica de fora."""
    ids = sorted(set(contratos))
    if not ids:
        return {}
    linhas = await db.todos(
        "SELECT DISTINCT ON (contrato_id) contrato_id, pd, faixa_risco, versao_modelo, "
        "data_referencia, escorado_em FROM serving.pd_contrato "
        "WHERE contrato_id = ANY(%s) ORDER BY contrato_id, data_referencia DESC", [ids])
    return {linha["contrato_id"]: {**linha, "pd": texto(linha["pd"])} for linha in linhas}


def contrato_resumo(linha: dict[str, Any], pd: dict[str, Any] | None) -> dict[str, Any]:
    return {
        "contrato_id": linha["contrato_id"], "modalidade": linha["modalidade"],
        "uf": linha["uf"], "safra": linha["safra"], "saldo_devedor": texto(linha["saldo_devedor"]),
        "dias_atraso": linha["dias_atraso"], "faixa_atraso": linha["faixa_atraso"],
        "provisao_estimada": texto(linha["provisao_estimada"]), "status": linha["status"],
        "pd": None if pd is None else {k: v for k, v in pd.items() if k != "contrato_id"},
    }


QUATRO_CASAS = Decimal("0.0001")
