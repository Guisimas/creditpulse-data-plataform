"""Regras de domínio do simulador (FR-016, FR-019, FR-029; research R15)."""

from __future__ import annotations

import random
from dataclasses import fields
from datetime import date, timedelta
from decimal import Decimal

import psycopg
import pytest

from simulator import __main__ as cli
from simulator.aleatorio import gerador
from simulator.configuracao import ConfigInvalida, carregar, fim_do_historico
from simulator.dominio import clientes, cpf, price
from simulator.dominio.propostas import ClienteExistente, Originador, taxa_do_contrato


def _anos_atras(dia: date, anos: int) -> date:
    try:
        return dia.replace(year=dia.year - anos)
    except ValueError:
        return dia.replace(year=dia.year - anos, day=28)


def _idade_aceita_pelo_banco(nascimento: date, dia_real: date) -> bool:
    """Mesma regra de `ck_cliente_idade_18_90`."""
    return _anos_atras(dia_real, 91) < nascimento <= _anos_atras(dia_real, 18)


# ------------------------------------------------------------------ CPF


def test_cpf_gerado_e_aceito_pelo_banco_e_unico(banco_migrado):
    gerados = [
        cpf.gerar(7, date(2025, 1, 1) + timedelta(days=d), i)
        for d in range(0, 730, 7)
        for i in range(0, 400, 3)
    ]
    assert len(set(gerados)) == len(gerados)
    assert all(cpf.valido(c) for c in gerados)
    with psycopg.connect(banco_migrado) as conn:
        aceitos = conn.execute(
            "SELECT bool_and(core.cpf_valido(c::char(11))) FROM unnest(%s::text[]) AS c",
            (gerados,),
        ).fetchone()[0]
    assert aceitos is True


def test_cpf_e_deterministico():
    assert cpf.gerar(1, date(2025, 3, 1), 5) == cpf.gerar(1, date(2025, 3, 1), 5)
    assert cpf.gerar(1, date(2025, 3, 1), 5) != cpf.gerar(2, date(2025, 3, 1), 5)


# ------------------------------------------------------------------ Price


@pytest.mark.parametrize("semente", range(30))
def test_price_soma_das_amortizacoes_e_o_principal(semente):
    rng = random.Random(semente)
    principal = Decimal(rng.randrange(300, 30000))
    taxa = Decimal(str(round(rng.uniform(0.016, 0.12), 4)))
    prazo = rng.randint(1, 84)
    plano = price.parcelas(principal, taxa, prazo, date(2025, 1, 31))
    assert len(plano) == prazo
    assert sum(p.amortizacao for p in plano) == principal
    assert all(isinstance(p.valor, Decimal) and p.valor.as_tuple().exponent == -2 for p in plano)
    # Parcelas fixas, exceto a última, que absorve o arredondamento.
    assert len({p.valor for p in plano[:-1]}) <= 1
    # A diferença da última vem só do meio centavo de arredondamento da prestação, acumulado com
    # juros ao longo do prazo (e do arredondamento dos juros de cada mês).
    acumulado = Decimal("0.005") * ((1 + taxa) ** prazo - 1) / taxa + Decimal("0.01") * prazo
    assert abs(plano[-1].valor - plano[0].valor) <= acumulado
    assert [p.numero for p in plano] == list(range(1, prazo + 1))
    assert all(a.vencimento < b.vencimento for a, b in zip(plano, plano[1:], strict=False))


# ------------------------------------------------------------------ dinheiro e faixas


def test_plano_nao_usa_float_em_valores_monetarios(config_reduzida):
    dia = date(2025, 4, 10)
    elegiveis = [ClienteExistente(i, "SP", 600) for i in range(1, 50)]
    plano = Originador(config_reduzida, dia, elegiveis).plano_historico()
    assert plano
    for proposta in plano:
        assert isinstance(proposta.valor_solicitado, Decimal)
        assert proposta.taxa_juros_mensal is None or isinstance(proposta.taxa_juros_mensal, Decimal)
        for campo in fields(proposta.cliente):
            assert not isinstance(getattr(proposta.cliente, campo.name), float)


@pytest.mark.parametrize("modalidade", ["consignado", "pessoal", "cartao"])
def test_taxa_do_contrato_sempre_na_faixa_do_produto(config_reduzida, modalidade):
    faixa = config_reduzida["produtos"][modalidade]["taxa_mensal"]
    minimo, maximo = (Decimal(str(v)) for v in faixa)
    rng = random.Random(1)
    for score in list(range(0, 1001, 10)) * 5:
        assert minimo <= taxa_do_contrato(rng, faixa, score) <= maximo


# ------------------------------------------------------------------ idade e data real


def test_idade_valida_na_data_simulada_e_em_qualquer_data_real_da_janela(config_reduzida):
    inicio = config_reduzida["historico"]["data_inicio"]
    fim = fim_do_historico(config_reduzida)
    datas_reais = [fim - timedelta(days=365), fim, fim + timedelta(days=730)]
    for deslocamento in range(0, 365, 9):
        dia = inicio + timedelta(days=deslocamento)
        for i in range(60):
            cliente = clientes.gerar(gerador(1, "t", dia, i), dia, "52998224725")
            idade_dias = (dia - cliente.data_nascimento).days
            assert clientes.IDADE_MIN * 365 <= idade_dias <= (clientes.IDADE_MAX + 1) * 365
            for dia_real in datas_reais:
                assert _idade_aceita_pelo_banco(cliente.data_nascimento, dia_real)


def test_data_real_fora_da_janela_e_recusada_antes_do_banco(tmp_path, monkeypatch):
    with pytest.raises(ConfigInvalida) as erro:
        carregar(hoje_real=date(2030, 1, 1))
    assert erro.value.campo == "historico.data_inicio"

    config = tmp_path / "antiga.toml"
    config.write_text("[historico]\ndata_inicio = 2015-01-01\n", encoding="utf-8")
    monkeypatch.setattr("db.conexao.RAIZ", tmp_path)  # sem .env: tocar no banco daria outro erro
    for chave in ("PG_HOST", "PG_SIMULADOR_SENHA", "PG_ADMIN_SENHA"):
        monkeypatch.delenv(chave, raising=False)
    assert cli.main(["seed", "--config", str(config)]) == 2
