"""Parâmetros da carga em `carga.toml`, validados antes de qualquer cálculo."""

from __future__ import annotations

import pytest

from analitico import config


def test_arquivo_publicado_e_valido():
    assert config.ler().min_contratos_safra == 30


@pytest.mark.parametrize(("linha", "valida"), [
    ("min_contratos_safra = 20", True),  # ajustável sem migração do banco
    ("min_contratos_safra = 0", False),
    ("cortes_risco = [0.2, 0.05]", False),
    ("fracao_datas_treino = 1.0", False),
    ("desconhecida = 1", False),
])
def test_validacao(tmp_path, linha, valida):
    arquivo = tmp_path / "carga.toml"
    arquivo.write_text(linha + "\n", encoding="utf-8")
    if valida:
        assert config.ler(arquivo).min_contratos_safra == 20
    else:
        with pytest.raises(config.ConfigInvalida):
            config.ler(arquivo)
