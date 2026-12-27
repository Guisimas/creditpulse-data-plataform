"""Modelos de resposta da API v1. Dinheiro e percentuais saem como texto decimal."""

from __future__ import annotations

from datetime import date, datetime
from typing import Annotated, Any

from pydantic import BaseModel, Field

TextoDecimal = Annotated[str, Field(pattern=r"^-?\d+(\.\d+)?$", examples=["15230.45"])]


class Pd(BaseModel):
    pd: TextoDecimal
    faixa_risco: str = Field(examples=["medio"])
    versao_modelo: str
    data_referencia: date
    escorado_em: datetime


class Features(BaseModel):
    dias_atraso_max: int
    qtd_propostas_24h: int
    comprometimento_renda: TextoDecimal
    saldo_total: TextoDecimal
    atualizado_em: datetime


class ContratoResumo(BaseModel):
    contrato_id: int
    modalidade: str
    uf: str
    safra: str
    saldo_devedor: TextoDecimal
    dias_atraso: int
    faixa_atraso: str
    provisao_estimada: TextoDecimal
    status: str
    pd: Pd | None


class RiscoCliente(BaseModel):
    cliente_id: int
    dia_referencia: date | None
    features: Features | None
    contratos: list[ContratoResumo]


class Transicao(BaseModel):
    evento_id: str
    faixa_anterior: str
    faixa_nova: str
    dias_atraso: int
    saldo_devedor: TextoDecimal
    data_referencia: date


class Contrato(ContratoResumo):
    cliente_id: int
    data_referencia: date
    atualizado_em: datetime
    transicoes: list[Transicao]


class Saldos(BaseModel):
    qtd_contratos: int
    saldo_total: TextoDecimal
    saldo_em_dia: TextoDecimal
    saldo_1_30: TextoDecimal
    saldo_31_60: TextoDecimal
    saldo_61_90: TextoDecimal
    saldo_mais_90: TextoDecimal
    over30_pct: TextoDecimal
    over90_pct: TextoDecimal
    provisao_total: TextoDecimal


class Segmento(Saldos):
    modalidade: str
    uf: str
    atualizado_em: datetime


class Filtro(BaseModel):
    modalidade: str | None
    uf: str | None


class Carteira(BaseModel):
    filtro: Filtro
    totais: Saldos
    segmentos: list[Segmento]


class Alerta(BaseModel):
    alerta_id: str
    tipo: str
    severidade: str
    entidade_tipo: str
    entidade: str = Field(description="CPF mascarado ou dispositivo abreviado; nunca em claro")
    descricao: str
    metricas: dict[str, Any]
    versao_regra: str
    janela_inicio: datetime | None
    janela_fim: datetime | None
    detectado_em: datetime
    status_envio: str
    enviado_em: datetime | None
    resumo_id: str | None


class PaginaAlertas(BaseModel):
    itens: list[Alerta]
    proximo_cursor: str | None


class Saude(BaseModel):
    status: str = Field(examples=["ok"])
    banco: str = Field(examples=["ok"])
    versao: str


class DetalheErro(BaseModel):
    codigo: str = Field(examples=["nao_encontrado"])
    mensagem: str


class ErroResposta(BaseModel):
    erro: DetalheErro

