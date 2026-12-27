"""`GET /v1/clientes/{cliente_id}/risco`."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Path

from api.banco import Banco
from api.erros import ErroApi
from api.modelos import RiscoCliente
from api.rotas.comum import ERROS, NAO_ENCONTRADO, banco, contrato_resumo, pd_do_dia, texto

rotas = APIRouter()


@rotas.get("/clientes/{cliente_id}/risco", response_model=RiscoCliente,
           responses={**ERROS,
                      404: {**NAO_ENCONTRADO, "description": "Cliente inexistente no serving"}},
           summary="Risco do cliente: features, contratos e PD do dia")
async def risco_cliente(cliente_id: Annotated[int, Path(ge=1)],
                        db: Annotated[Banco, Depends(banco)]) -> dict:
    contratos = await db.todos(
        "SELECT contrato_id, modalidade, uf, safra, saldo_devedor, dias_atraso, faixa_atraso, "
        "provisao_estimada, status FROM serving.posicao_contrato WHERE cliente_id = %s "
        "ORDER BY contrato_id", [cliente_id])
    features = await db.um(
        "SELECT dias_atraso_max, qtd_propostas_24h, comprometimento_renda, saldo_total, "
        "atualizado_em FROM serving.cliente_features WHERE cliente_id = %s", [cliente_id])
    if not contratos and features is None:
        raise ErroApi(404, f"cliente {cliente_id} não existe no serving")
    dia = await db.um("SELECT max(data_referencia) AS dia FROM serving.posicao_contrato")
    pds = await pd_do_dia(db, (c["contrato_id"] for c in contratos))
    return {
        "cliente_id": cliente_id,
        "dia_referencia": dia["dia"] if dia else None,
        "features": None if features is None else {
            **features, "comprometimento_renda": texto(features["comprometimento_renda"]),
            "saldo_total": texto(features["saldo_total"])},
        "contratos": [contrato_resumo(c, pds.get(c["contrato_id"])) for c in contratos],
    }
