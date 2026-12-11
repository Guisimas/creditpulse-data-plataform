"""Leitura, validação, hash e precedência da configuração (contracts/configuracao-simulador.md)."""

from __future__ import annotations

import copy
from datetime import date

import pytest

from simulator.configuracao import (
    ConfigInvalida,
    carregar,
    hash_config,
    validar,
    validar_produtos,
)

HOJE = date(2026, 6, 1)
PADRAO = carregar(hoje_real=HOJE)

# (campo, caminho, valor inválido)
INVALIDOS = [
    ("semente", ("semente",), -1),
    ("historico.dias", ("historico", "dias"), 0),
    ("historico.dias", ("historico", "dias"), 731),
    ("historico.clientes", ("historico", "clientes"), 0),
    ("historico.data_inicio", ("historico", "data_inicio"), date(2020, 1, 1)),
    ("produtos.pessoal.prazo_meses", ("produtos", "pessoal", "prazo_meses"), [10, 5]),
    ("atraso.base.cartao", ("atraso", "base", "cartao"), 1.5),
    ("atraso.base", ("atraso", "base", "consignado"), 0.5),
    ("atraso.safra_piorada", ("atraso", "safra_piorada"), "2025-09"),
    ("atraso.safra_piorada", ("atraso", "safra_piorada"), "abril"),
    ("rajadas.propostas", ("rajadas", "propostas"), [4, 8]),
    ("rajadas.janela_minutos_simulados", ("rajadas", "janela_minutos_simulados"), 11),
    ("concentracao.uf", ("concentracao", "uf"), "XX"),
    ("ao_vivo.ritmo_originacao", ("ao_vivo", "ritmo_originacao"), 4),
    ("ao_vivo.ritmo_originacao", ("ao_vivo", "ritmo_originacao"), 51),
    ("ao_vivo.segundos_por_dia", ("ao_vivo", "segundos_por_dia"), 0),
    ("ao_vivo.max_minutos", ("ao_vivo", "max_minutos"), 0),
]


def _com(caminho, valor):
    dados = copy.deepcopy(PADRAO)
    alvo = dados
    for parte in caminho[:-1]:
        alvo = alvo[parte]
    alvo[caminho[-1]] = valor
    return dados


@pytest.mark.parametrize("campo,caminho,valor", INVALIDOS, ids=lambda v: str(v))
def test_regra_recusa_o_invalido_com_o_nome_do_campo(campo, caminho, valor):
    with pytest.raises(ConfigInvalida) as erro:
        validar(_com(caminho, valor), HOJE)
    assert erro.value.campo == campo
    assert campo in str(erro.value)


def test_padrao_e_valido():
    validar(PADRAO, HOJE)


PRODUTOS_BANCO = [
    ("consignado", 0.0160, 0.0210, 84),
    ("pessoal", 0.0350, 0.0650, 48),
    ("cartao", 0.0600, 0.1200, 24),
]


def test_produtos_conferidos_contra_o_banco():
    validar_produtos(PADRAO, PRODUTOS_BANCO)
    with pytest.raises(ConfigInvalida, match="produtos.cartao.taxa_mensal"):
        validar_produtos(_com(("produtos", "cartao", "taxa_mensal"), [0.05, 0.12]), PRODUTOS_BANCO)
    with pytest.raises(ConfigInvalida, match="produtos.pessoal.prazo_meses"):
        validar_produtos(_com(("produtos", "pessoal", "prazo_meses"), [6, 60]), PRODUTOS_BANCO)


def test_hash_estavel_e_independente_do_ao_vivo():
    assert hash_config(PADRAO) == hash_config(copy.deepcopy(PADRAO))
    assert hash_config(PADRAO) == hash_config(_com(("ao_vivo", "ritmo_originacao"), 40))
    assert hash_config(PADRAO) != hash_config(_com(("historico", "clientes"), 19000))
    assert len(hash_config(PADRAO)) == 64


def test_precedencia_opcao_ambiente_arquivo_padrao(tmp_path):
    arquivo = tmp_path / "c.toml"
    arquivo.write_text("semente = 11\n[ao_vivo]\nritmo_originacao = 10\n", encoding="utf-8")
    assert carregar(hoje_real=HOJE)["semente"] == 20261211
    assert carregar(arquivo, hoje_real=HOJE)["semente"] == 11
    ambiente = {"SIM_SEMENTE": "22", "SIM_RITMO": "30", "SIM_MAX_MINUTOS": "5"}
    cfg = carregar(arquivo, ambiente, hoje_real=HOJE)
    assert (cfg["semente"], cfg["ao_vivo"]["ritmo_originacao"]) == (22, 30)
    assert cfg["ao_vivo"]["max_minutos"] == 5
    cfg = carregar(arquivo, ambiente, {"semente": 33, "ritmo_originacao": 45}, hoje_real=HOJE)
    assert (cfg["semente"], cfg["ao_vivo"]["ritmo_originacao"]) == (33, 45)
