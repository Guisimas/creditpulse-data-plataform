"""`GET /v1/alertas`: lidos sempre da visão `alerta_consumo` (CPF mascarado, dispositivo
abreviado), com paginação estável por cursor (`detectado_em`, `alerta_id`)."""

from __future__ import annotations

import base64
import json
from datetime import datetime
from enum import StrEnum
from typing import Annotated, Any

from fastapi import APIRouter, Depends, Query

from api.banco import Banco
from api.erros import ErroApi
from api.modelos import PaginaAlertas
from api.rotas.comum import ERROS, banco

rotas = APIRouter()


class Tipo(StrEnum):
    FAIXA_ATRASO = "FAIXA_ATRASO"
    VELOCITY_CHECK = "VELOCITY_CHECK"
    CONCENTRACAO = "CONCENTRACAO"


class Severidade(StrEnum):
    INFO = "INFO"
    ATENCAO = "ATENCAO"
    CRITICO = "CRITICO"


def codificar_cursor(detectado_em: datetime, alerta_id: str) -> str:
    bruto = json.dumps({"d": detectado_em.isoformat(), "i": alerta_id}).encode()
    return base64.urlsafe_b64encode(bruto).decode().rstrip("=")


def decodificar_cursor(cursor: str) -> tuple[datetime, str]:
    try:
        bruto = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4))
        dados = json.loads(bruto)
        return datetime.fromisoformat(dados["d"]), str(dados["i"])
    except (ValueError, KeyError, TypeError) as erro:
        raise ErroApi(422, "cursor: inválido") from erro


def _item(linha: dict[str, Any]) -> dict[str, Any]:
    item = {k: v for k, v in linha.items() if k != "entidade_exibida"}
    item["entidade"] = linha["entidade_exibida"]
    return item


@rotas.get("/alertas", response_model=PaginaAlertas, responses=ERROS,
           summary="Alertas, do mais recente para o mais antigo")
async def alertas(
    db: Annotated[Banco, Depends(banco)],
    tipo: Annotated[list[Tipo] | None, Query()] = None,
    severidade: Annotated[list[Severidade] | None, Query()] = None,
    desde: Annotated[datetime | None, Query()] = None,
    ate: Annotated[datetime | None, Query()] = None,
    limite: Annotated[int, Query(ge=1, le=200)] = 50,
    cursor: Annotated[str | None, Query()] = None,
) -> dict:
    for nome, valor in (("desde", desde), ("ate", ate)):
        if valor is not None and valor.tzinfo is None:
            raise ErroApi(422, f"{nome}: o instante precisa de fuso (ex.: 2026-12-25T14:00:00Z)")
    if desde and ate and desde > ate:
        raise ErroApi(422, "desde: posterior a ate")
    condicoes, parametros = [], {}
    if tipo:
        condicoes.append("tipo = ANY(%(tipos)s)")
        parametros["tipos"] = [t.value for t in tipo]
    if severidade:
        condicoes.append("severidade = ANY(%(severidades)s)")
        parametros["severidades"] = [s.value for s in severidade]
    if desde:
        condicoes.append("detectado_em >= %(desde)s")
        parametros["desde"] = desde
    if ate:
        condicoes.append("detectado_em <= %(ate)s")
        parametros["ate"] = ate
    if not desde and not ate:
        condicoes.append("gravado_em >= now() - interval '7 days'")
    if cursor:
        parametros["c_d"], parametros["c_i"] = decodificar_cursor(cursor)
        condicoes.append("(detectado_em, alerta_id) < (%(c_d)s, %(c_i)s::UUID)")
    parametros["limite"] = limite + 1
    onde = " AND ".join(condicoes) or "TRUE"
    linhas = await db.todos(
        "SELECT alerta_id::TEXT AS alerta_id, tipo, severidade, entidade_tipo, entidade_exibida, "
        "descricao, metricas, versao_regra, janela_inicio, janela_fim, detectado_em, "
        "status_envio, enviado_em, resumo_id::TEXT AS resumo_id FROM serving.alerta_consumo "
        f"WHERE {onde} ORDER BY detectado_em DESC, alerta_id DESC LIMIT %(limite)s", parametros)
    pagina = linhas[:limite]
    proximo = None
    if len(linhas) > limite:
        ultimo = pagina[-1]
        proximo = codificar_cursor(ultimo["detectado_em"], ultimo["alerta_id"])
    return {"itens": [_item(x) for x in pagina], "proximo_cursor": proximo}
