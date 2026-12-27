"""`GET /v1/contratos/{contrato_id}`."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Path

from api.banco import Banco
from api.erros import ErroApi
from api.modelos import Contrato
from api.rotas.comum import ERROS, NAO_ENCONTRADO, banco, contrato_resumo, pd_do_dia, texto

rotas = APIRouter()


@rotas.get("/contratos/{contrato_id}", response_model=Contrato,
           responses={**ERROS,
                      404: {**NAO_ENCONTRADO, "description": "Contrato inexistente no serving"}},
           summary="Posição do contrato, PD do dia e transições de faixa")
async def contrato(contrato_id: Annotated[int, Path(ge=1)],
                   db: Annotated[Banco, Depends(banco)]) -> dict:
    linha = await db.um(
        "SELECT contrato_id, cliente_id, modalidade, uf, safra, saldo_devedor, dias_atraso, "
        "faixa_atraso, provisao_estimada, status, data_referencia, atualizado_em "
        "FROM serving.posicao_contrato WHERE contrato_id = %s", [contrato_id])
    if linha is None:
        raise ErroApi(404, f"contrato {contrato_id} não existe no serving")
    pds = await pd_do_dia(db, [contrato_id])
    transicoes = await db.todos(
        "SELECT evento_id::TEXT AS evento_id, faixa_anterior, faixa_nova, dias_atraso, "
        "saldo_devedor, data_referencia FROM serving.transicao_faixa WHERE contrato_id = %s "
        "ORDER BY data_referencia, processado_em, evento_id", [contrato_id])
    return {
        **contrato_resumo(linha, pds.get(contrato_id)),
        "cliente_id": linha["cliente_id"], "data_referencia": linha["data_referencia"],
        "atualizado_em": linha["atualizado_em"],
        "transicoes": [{**t, "saldo_devedor": texto(t["saldo_devedor"])} for t in transicoes],
    }
