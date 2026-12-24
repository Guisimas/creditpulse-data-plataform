"""Seção `[concentracao_ao_vivo]` do simulador (fase 3)."""

from __future__ import annotations

import copy
from datetime import date, timedelta

import pytest

from simulator.configuracao import (
    ConfigInvalida,
    carregar,
    fim_do_historico,
    hash_config,
    validar,
)
from simulator.dominio.propostas import Originador
from simulator.dominio.rajadas import extras_concentracao, periodo_concentracao

HOJE = date(2026, 6, 1)
PADRAO = carregar(hoje_real=HOJE)


def _sem_secao():
    dados = copy.deepcopy(PADRAO)
    dados.pop("concentracao_ao_vivo")
    return dados


def _dias_do_historico(cfg):
    h = cfg["historico"]
    return [h["data_inicio"] + timedelta(days=i) for i in range(h["dias"])]


def test_padrao_traz_a_secao_e_e_valido():
    cv = PADRAO["concentracao_ao_vivo"]
    esperado = ("pessoal", "BA", 30, 44)
    assert (cv["modalidade"], cv["uf"], cv["inicio_dia"], cv["fim_dia"]) == esperado
    validar(PADRAO, HOJE)


def test_historico_identico_com_a_secao_nova():
    sem = _sem_secao()
    assert hash_config(PADRAO) == hash_config(sem)
    base = Originador(PADRAO, PADRAO["historico"]["data_inicio"], []).base_por_dia
    for dia in _dias_do_historico(PADRAO):
        assert extras_concentracao(PADRAO, dia, base) == extras_concentracao(sem, dia, base), dia
    # O plano completo de alguns dias, inclusive os da concentração histórica.
    c = PADRAO["concentracao"]
    for dia in (PADRAO["historico"]["data_inicio"], c["inicio"], c["fim"],
                fim_do_historico(PADRAO)):
        com_secao = Originador(PADRAO, dia, []).plano_historico()
        sem_secao = Originador(sem, dia, []).plano_historico()
        assert len(com_secao) == len(sem_secao)
        assert repr(com_secao) == repr(sem_secao)


def test_extras_so_nos_dias_30_a_44_depois_do_historico():
    fim = fim_do_historico(PADRAO)
    base = Originador(PADRAO, fim, []).base_por_dia
    for n in range(1, 61):
        dia = fim + timedelta(days=n)
        extras = extras_concentracao(PADRAO, dia, base)
        if 30 <= n <= 44:
            assert extras > 0, n
            assert periodo_concentracao(PADRAO, dia)["uf"] == "BA"
        else:
            assert extras == 0, n


def test_plano_ao_vivo_usa_a_uf_e_a_modalidade_da_secao():
    dados = copy.deepcopy(PADRAO)
    dados["concentracao_ao_vivo"].update(uf="RS", modalidade="consignado")
    dia = fim_do_historico(dados) + timedelta(days=31)
    plano = Originador(dados, dia, []).plano_por_orcamento(10_000, lambda p: 1)
    concentrados = [p for p in plano if p.cliente_novo and p.cliente.uf == "RS"
                    and p.modalidade == "consignado"]
    assert concentrados


@pytest.mark.parametrize("campo,chave,valor", [
    ("concentracao_ao_vivo.inicio_dia", "inicio_dia", 50),
    ("concentracao_ao_vivo.modalidade", "modalidade", "imobiliario"),
    ("concentracao_ao_vivo.uf", "uf", "XX"),
])
def test_validacao_recusa(campo, chave, valor):
    dados = copy.deepcopy(PADRAO)
    dados["concentracao_ao_vivo"][chave] = valor
    with pytest.raises(ConfigInvalida) as erro:
        validar(dados, HOJE)
    assert erro.value.campo == campo
