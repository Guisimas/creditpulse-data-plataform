"""Geração de clientes sintéticos (data-model.md, core.cliente)."""

from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import ROUND_HALF_EVEN, Decimal

# Participação aproximada de cada UF na população; capital usada como município.
UF_PESO_CAPITAL = {
    "SP": (21.9, "São Paulo"), "MG": (10.0, "Belo Horizonte"), "RJ": (7.9, "Rio de Janeiro"),
    "BA": (7.0, "Salvador"), "PR": (5.6, "Curitiba"), "RS": (5.3, "Porto Alegre"),
    "PE": (4.5, "Recife"), "CE": (4.3, "Fortaleza"), "PA": (4.0, "Belém"),
    "SC": (3.7, "Florianópolis"), "GO": (3.5, "Goiânia"), "MA": (3.3, "São Luís"),
    "PB": (1.9, "João Pessoa"), "AM": (1.9, "Manaus"), "ES": (1.9, "Vitória"),
    "MT": (1.8, "Cuiabá"), "RN": (1.6, "Natal"), "PI": (1.6, "Teresina"),
    "AL": (1.5, "Maceió"), "DF": (1.4, "Brasília"), "MS": (1.4, "Campo Grande"),
    "SE": (1.1, "Aracaju"), "RO": (0.8, "Porto Velho"), "TO": (0.7, "Palmas"),
    "AC": (0.4, "Rio Branco"), "AP": (0.4, "Macapá"), "RR": (0.3, "Boa Vista"),
}
REGIAO = {
    **dict.fromkeys(("AC", "AP", "AM", "PA", "RO", "RR", "TO"), "N"),
    **dict.fromkeys(("AL", "BA", "CE", "MA", "PB", "PE", "PI", "RN", "SE"), "NE"),
    **dict.fromkeys(("DF", "GO", "MT", "MS"), "CO"),
    **dict.fromkeys(("ES", "MG", "RJ", "SP"), "SE"),
    **dict.fromkeys(("PR", "RS", "SC"), "S"),
}
_UFS = list(UF_PESO_CAPITAL)
_PESOS = [UF_PESO_CAPITAL[uf][0] for uf in _UFS]

NOMES = (
    "Ana", "Bruno", "Carla", "Daniel", "Eduarda", "Felipe", "Gabriela", "Henrique", "Isabela",
    "João", "Karina", "Lucas", "Mariana", "Nicolas", "Olívia", "Pedro", "Rafaela", "Samuel",
    "Talita", "Vinícius", "Yasmin", "Antônio", "Beatriz", "Caio", "Débora", "Enzo", "Fernanda",
)
SOBRENOMES = (
    "Silva", "Santos", "Oliveira", "Souza", "Rodrigues", "Ferreira", "Alves", "Pereira",
    "Lima", "Gomes", "Costa", "Ribeiro", "Martins", "Carvalho", "Almeida", "Lopes", "Soares",
    "Fernandes", "Vieira", "Barbosa", "Rocha", "Dias", "Nascimento", "Andrade", "Moreira",
)
IDADE_MIN, IDADE_MAX = 19, 87  # na data simulada; continua em 18–90 na data real (R15)
CENTAVO = Decimal("0.01")


@dataclass(frozen=True)
class NovoCliente:
    cpf: str
    nome: str
    data_nascimento: date
    uf: str
    municipio: str
    renda_mensal: Decimal
    score_bureau: int


def gerar(rng: random.Random, dia: date, cpf: str, uf: str | None = None) -> NovoCliente:
    """Cliente novo com idade de 19 a 87 anos na data simulada `dia` (research R15)."""
    uf = uf or rng.choices(_UFS, weights=_PESOS)[0]
    idade_dias = rng.randint(IDADE_MIN * 366, IDADE_MAX * 365)
    score = max(0, min(1000, round(rng.gauss(600, 150))))
    renda = Decimal(1412 + rng.expovariate(1 / 3500)).quantize(CENTAVO, ROUND_HALF_EVEN)
    return NovoCliente(
        cpf=cpf,
        nome=f"{rng.choice(NOMES)} {rng.choice(SOBRENOMES)} {rng.choice(SOBRENOMES)}",
        data_nascimento=dia - timedelta(days=idade_dias),
        uf=uf,
        municipio=UF_PESO_CAPITAL[uf][1],
        renda_mensal=renda,
        score_bureau=score,
    )
