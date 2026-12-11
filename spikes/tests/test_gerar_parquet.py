import json
from decimal import Decimal

import pyarrow.parquet as pq

from spikes import gerar_parquet
from spikes.config import CAMINHO_PARQUET


def test_mesma_semente_gera_o_mesmo_resultado(tmp_path):
    primeiro = gerar_parquet.gerar(tmp_path / "a")
    segundo = gerar_parquet.gerar(tmp_path / "b")
    assert pq.read_table(primeiro).equals(pq.read_table(segundo))
    esperado_a = json.loads((tmp_path / "a" / "esperado.json").read_text("utf-8"))
    esperado_b = json.loads((tmp_path / "b" / "esperado.json").read_text("utf-8"))
    assert esperado_a == esperado_b


def test_regras_do_parquet_de_teste(tmp_path):
    arquivo = gerar_parquet.gerar(tmp_path)
    assert arquivo.relative_to(tmp_path).as_posix() == CAMINHO_PARQUET
    tabela = pq.read_table(arquivo).to_pylist()
    assert [linha["id"] for linha in tabela] == list(range(1, 1001))
    assert all(linha["valor"] > 0 for linha in tabela)
    assert {linha["data"].isoformat() for linha in tabela} == {"2026-12-09"}
    esperado = json.loads((tmp_path / "esperado.json").read_text("utf-8"))
    assert esperado["linhas"] == 1000
    assert Decimal(esperado["soma_valor"]) == sum(linha["valor"] for linha in tabela)
