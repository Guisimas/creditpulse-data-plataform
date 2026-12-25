"""Originação: propostas, decisão e condições do contrato.

Os instantes `criado_em` e `decidido_em` são simulados: o dia simulado mais uma fração do dia, no
fuso de São Paulo (UTC-3, sem horário de verão desde 2019). O `Originador` monta o plano de um
dia a partir de geradores derivados da semente e do dia, então o mesmo estado inicial do dia dá
sempre o mesmo plano: é o que permite retomar a carga e o ao vivo sem repetir nem pular.
"""

from __future__ import annotations

import random
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import ROUND_HALF_EVEN, Decimal
from typing import Any
from uuid import UUID

from simulator.aleatorio import gerador, uuid_deterministico
from simulator.dominio import clientes
from simulator.dominio import cpf as gerador_cpf
from simulator.dominio.clientes import NovoCliente
from simulator.dominio.rajadas import (
    Rajada,
    extras_concentracao,
    periodo_concentracao,
    rajadas_do_dia,
)

FUSO = timezone(timedelta(hours=-3), "America/Sao_Paulo")
QUATRO_CASAS = Decimal("0.0001")
CANAIS = ("app", "agencia", "correspondente")
PESO_CANAIS = (0.60, 0.25, 0.15)
MOTIVOS = ("renda_insuficiente", "politica_credito", "comprometimento_renda")
SEGUNDOS_DIA = 86_400


@dataclass(frozen=True)
class ClienteExistente:
    cliente_id: int
    uf: str
    score_bureau: int


Cliente = ClienteExistente | NovoCliente


@dataclass(frozen=True)
class PlanoProposta:
    cliente: Cliente
    cliente_novo: bool  # primeira proposta deste cliente novo (insere o cliente)
    modalidade: str
    dispositivo_id: UUID
    canal: str
    valor_solicitado: Decimal
    prazo_meses: int
    criado_em: datetime
    status: str
    motivo_recusa: str | None
    decidido_em: datetime
    taxa_juros_mensal: Decimal | None  # só nas aprovadas

    @property
    def aprovada(self) -> bool:
        return self.status == "aprovada"

    @property
    def uf(self) -> str:
        return self.cliente.uf

    @property
    def score(self) -> int:
        return self.cliente.score_bureau


def inicio_do_dia(dia: date) -> datetime:
    return datetime.combine(dia, time(0), FUSO)


def instante(dia: date, segundos: float) -> datetime:
    return inicio_do_dia(dia) + timedelta(seconds=min(max(segundos, 0), SEGUNDOS_DIA - 1))


def taxa_do_contrato(rng: random.Random, faixa: Sequence[float], score: int) -> Decimal:
    """Taxa dentro da faixa do produto: score maior, taxa menor (com ruído)."""
    minimo, maximo = (Decimal(str(v)) for v in faixa)
    posicao = Decimal(str(min(1.0, max(0.0, 1 - score / 1000 + rng.uniform(-0.15, 0.15)))))
    taxa = (minimo + (maximo - minimo) * posicao).quantize(QUATRO_CASAS, ROUND_HALF_EVEN)
    return min(max(taxa, minimo), maximo)


def decidir(rng: random.Random, score: int, taxa_aprovacao: float) -> tuple[str, str | None]:
    chance = min(0.97, max(0.05, taxa_aprovacao + (score - 600) / 800))
    if rng.random() < chance:
        return "aprovada", None
    if rng.random() < 0.10:
        return "cancelada", None
    if score < 450:
        return "recusada", "score_insuficiente"
    return "recusada", rng.choice(MOTIVOS)


class Originador:
    """Plano de originação de um dia simulado."""

    def __init__(
        self,
        cfg: Mapping[str, Any],
        dia: date,
        elegiveis: Sequence[ClienteExistente],
    ) -> None:
        self.cfg = cfg
        self.semente: int = cfg["semente"]
        self.dia = dia
        self.elegiveis = elegiveis
        h = cfg["historico"]
        self.propostas_esperadas = h["contratos_alvo"] / h["taxa_aprovacao"]
        self.base_por_dia = self.propostas_esperadas / h["dias"]
        self.chance_cliente_novo = min(1.0, h["clientes"] / self.propostas_esperadas)
        self._modalidades = list(cfg["produtos"])
        self._pesos = [cfg["produtos"][m]["peso"] for m in self._modalidades]
        self._novos = 0

    # ------------------------------------------------------------ clientes

    def _cliente_novo(self, uf: str | None = None) -> NovoCliente:
        indice = self._novos
        self._novos += 1
        rng = gerador(self.semente, "cliente", self.dia, indice)
        return clientes.gerar(rng, self.dia, gerador_cpf.gerar(self.semente, self.dia, indice), uf)

    def _escolher_cliente(self, rng: random.Random) -> tuple[Cliente, bool]:
        if not self.elegiveis or rng.random() < self.chance_cliente_novo:
            return self._cliente_novo(), True
        return self.elegiveis[rng.randrange(len(self.elegiveis))], False

    # ------------------------------------------------------------ propostas

    def _proposta(
        self,
        rng: random.Random,
        cliente: Cliente,
        cliente_novo: bool,
        criado_em: datetime,
        modalidade: str | None = None,
        dispositivo_id: UUID | None = None,
        decisao: tuple[str, str | None] | None = None,
    ) -> PlanoProposta:
        modalidade = modalidade or rng.choices(self._modalidades, weights=self._pesos)[0]
        produto = self.cfg["produtos"][modalidade]
        valor_min, valor_max = produto["valor"]
        valor = Decimal(int(rng.uniform(valor_min, valor_max) / 50) * 50 or 50)
        prazo = rng.randint(*produto["prazo_meses"])
        status, motivo = decisao or decidir(
            rng, cliente.score_bureau, self.cfg["historico"]["taxa_aprovacao"]
        )
        decidido_em = min(
            criado_em + timedelta(seconds=rng.uniform(30, 7200)),
            inicio_do_dia(self.dia) + timedelta(seconds=SEGUNDOS_DIA - 1),
        )
        taxa = None
        if status == "aprovada":
            taxa = taxa_do_contrato(rng, produto["taxa_mensal"], cliente.score_bureau)
        return PlanoProposta(
            cliente=cliente,
            cliente_novo=cliente_novo,
            modalidade=modalidade,
            dispositivo_id=dispositivo_id or uuid_deterministico(rng),
            canal=rng.choices(CANAIS, weights=PESO_CANAIS)[0],
            valor_solicitado=valor,
            prazo_meses=prazo,
            criado_em=criado_em,
            status=status,
            motivo_recusa=motivo,
            decidido_em=decidido_em,
            taxa_juros_mensal=taxa,
        )

    def _normal(self, rng: random.Random) -> PlanoProposta:
        cliente, novo = self._escolher_cliente(rng)
        return self._proposta(rng, cliente, novo, instante(self.dia, rng.uniform(0, SEGUNDOS_DIA)))

    def _rajada(self, rajada: Rajada) -> list[PlanoProposta]:
        """5 a 8 propostas do mesmo CPF ou do mesmo dispositivo em poucos minutos."""
        rng = gerador(self.semente, "rajada", self.dia, rajada.indice)
        inicio = rng.uniform(8 * 3600, 20 * 3600)
        janela = rajada.janela_minutos * 60 - 1
        momentos = sorted(inicio + rng.uniform(0, janela) for _ in range(rajada.propostas))
        dispositivo = uuid_deterministico(rng)
        cliente_fixo, novo_fixo = self._escolher_cliente(rng)
        plano = []
        for i, momento in enumerate(momentos):
            # A primeira é decidida normalmente; as seguintes caem na regra antifraude.
            decisao = None if i == 0 else ("recusada", "suspeita_fraude")
            if rajada.tipo == "cpf":
                cliente, novo, aparelho = cliente_fixo, novo_fixo and i == 0, None
            else:
                (cliente, novo), aparelho = self._escolher_cliente(rng), dispositivo
            plano.append(
                self._proposta(
                    rng, cliente, novo, instante(self.dia, momento),
                    dispositivo_id=aparelho, decisao=decisao,
                )
            )
        return plano

    def _concentracao(self) -> list[PlanoProposta]:
        """Crescimento forte de uma modalidade numa UF, com clientes novos daquela UF."""
        quantidade = extras_concentracao(self.cfg, self.dia, self.base_por_dia)
        if quantidade == 0:
            return []
        rng = gerador(self.semente, "concentracao", self.dia)
        c = periodo_concentracao(self.cfg, self.dia)
        plano = []
        for _ in range(quantidade):
            cliente = self._cliente_novo(c["uf"])
            momento = instante(self.dia, rng.uniform(0, SEGUNDOS_DIA))
            plano.append(self._proposta(rng, cliente, True, momento, modalidade=c["modalidade"]))
        return plano

    def _especiais(self) -> list[PlanoProposta]:
        plano = []
        for rajada in rajadas_do_dia(self.cfg, self.dia):
            plano.extend(self._rajada(rajada))
        plano.extend(self._concentracao())
        return plano

    # ------------------------------------------------------------ planos

    def plano_historico(self) -> list[PlanoProposta]:
        """Quantidade do dia em torno da média (±15%), mais rajadas e concentração."""
        especiais = self._especiais()
        rng = gerador(self.semente, "originacao", self.dia)
        quantidade = round(self.base_por_dia * rng.uniform(0.85, 1.15))
        plano = especiais + [self._normal(rng) for _ in range(quantidade)]
        return sorted(plano, key=lambda p: p.criado_em)

    def plano_por_orcamento(
        self, orcamento: int, linhas: Callable[[PlanoProposta], int]
    ) -> list[PlanoProposta]:
        """Ao vivo: propostas até o orçamento de linhas de originação, sem passar de 15% dele."""
        plano = self._especiais()
        total = sum(linhas(p) for p in plano)
        rng = gerador(self.semente, "ao_vivo", self.dia)
        tentativas = 0
        while total < orcamento and tentativas < 200:
            candidata = self._normal(rng)
            custo = linhas(candidata)
            if total + custo > orcamento * 1.15:
                tentativas += 1
                if candidata.cliente_novo:
                    self._novos -= 1  # o índice do cliente descartado volta a ficar livre
                continue
            plano.append(candidata)
            total += custo
        return sorted(plano, key=lambda p: p.criado_em)
