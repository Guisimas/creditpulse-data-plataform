"""Gerador dos contratos validados e do recurso de produtos."""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import fastavro
import pytest

from contracts import convencoes as c
from flink import contratos

TABELAS = ("cliente", "proposta", "contrato", "parcela", "pagamento", "calendario_operacional")
METADADOS = ["op", "lsn", "tx_id", "commit_em", "dia_simulado", "origem_topico",
             "origem_particao", "origem_offset", "contrato_versao"]


@pytest.fixture
def pasta(tmp_path: Path) -> Path:
    shutil.copytree(c.PASTA / "cdc", tmp_path / "cdc")
    contratos.gerar(tmp_path)
    return tmp_path


def _campos(pasta: Path, tabela: str) -> dict[str, dict]:
    caminho = pasta / "valido" / f"valido.core.{tabela}-value.avsc"
    return {f["name"]: f for f in json.loads(caminho.read_text(encoding="utf-8"))["fields"]}


def test_gera_os_doze_arquivos_validos_e_canonicos(pasta):
    arquivos = sorted((pasta / "valido").glob("*.avsc"))
    assert [a.name for a in arquivos] == sorted(
        f"valido.core.{t}{s}.avsc" for t in TABELAS for s in ("-key", "-value")
    )
    for arquivo in arquivos:
        schema = json.loads(arquivo.read_text(encoding="utf-8"))
        fastavro.parse_schema(schema)
        assert arquivo.read_text(encoding="utf-8") == c.canonico(schema)
        assert "connect.name" not in arquivo.read_text(encoding="utf-8")


def test_tipos_convertidos(pasta):
    parcela = _campos(pasta, "parcela")
    assert parcela["valor_parcela"]["type"] == {
        "type": "bytes", "logicalType": "decimal", "precision": 12, "scale": 2}
    assert parcela["data_vencimento"]["type"] == {"type": "int", "logicalType": "date"}
    assert parcela["numero"]["type"] == "int"
    assert parcela["data_pagamento"]["type"] == ["null", {"type": "int", "logicalType": "date"}]
    assert parcela["data_pagamento"]["default"] is None
    assert "default" not in parcela["valor_pago"]  # obrigatório no validado

    contrato = _campos(pasta, "contrato")
    assert contrato["taxa_juros_mensal"]["type"]["scale"] == 4
    assert contrato["atualizado_em"]["type"] == {"type": "long", "logicalType": "timestamp-millis"}

    proposta = _campos(pasta, "proposta")
    assert proposta["dispositivo_id"]["type"] == {"type": "string", "logicalType": "uuid"}
    assert proposta["criado_em"]["type"] == {"type": "long", "logicalType": "timestamp-millis"}
    assert proposta["decidido_em"]["type"] == [
        "null", {"type": "long", "logicalType": "timestamp-millis"}]
    assert _campos(pasta, "pagamento")["idempotency_key"]["type"]["logicalType"] == "uuid"
    assert _campos(pasta, "cliente")["cpf"]["type"] == "string"  # tópico interno: CPF em claro


def test_coluna_opcional_da_origem_sai_opcional_com_default(pasta):
    versao = _campos(pasta, "proposta")["versao_politica"]
    assert versao["type"] == ["null", "string"]
    assert versao["default"] is None


@pytest.mark.parametrize("tabela", TABELAS)
def test_metadados_no_fim_de_cada_valor(pasta, tabela):
    campos = _campos(pasta, tabela)
    assert list(campos)[-len(METADADOS):] == METADADOS
    assert campos["commit_em"]["type"] == {"type": "long", "logicalType": "timestamp-millis"}
    assert campos["dia_simulado"]["type"] == {"type": "int", "logicalType": "date"}
    assert campos["tx_id"]["type"] == ["null", "long"] and campos["tx_id"]["default"] is None
    assert campos["lsn"]["type"] == "long"
    assert campos["origem_particao"]["type"] == "int"
    assert campos["contrato_versao"]["type"] == "int"


def test_chaves_com_tipos_convertidos(pasta):
    chave = json.loads((pasta / "valido" / "valido.core.calendario_operacional-key.avsc")
                       .read_text(encoding="utf-8"))
    assert chave["fields"] == [
        {"name": "data_referencia", "type": {"type": "int", "logicalType": "date"}}]
    chave = json.loads((pasta / "valido" / "valido.core.contrato-key.avsc")
                       .read_text(encoding="utf-8"))
    assert chave["fields"] == [{"name": "contrato_id", "type": "long"}]


def test_segunda_execucao_nao_muda_nenhum_arquivo(pasta):
    antes = {p.name: p.read_bytes() for p in (pasta / "valido").glob("*.avsc")}
    assert contratos.gerar(pasta) == []  # nada escrito
    assert {p.name: p.read_bytes() for p in (pasta / "valido").glob("*.avsc")} == antes


def test_conferir_acusa_arquivo_desatualizado(pasta, tmp_path):
    produtos = tmp_path / "produtos.csv"
    produtos.write_text(contratos.produtos_csv(), encoding="utf-8", newline="\n")
    assert contratos.conferir(pasta, produtos) == []
    alvo = pasta / "valido" / "valido.core.cliente-value.avsc"
    alvo.write_text(alvo.read_text(encoding="utf-8").replace('"cpf"', '"documento"'),
                    encoding="utf-8")
    produtos.write_text("produto_id,modalidade\n1,pessoal\n", encoding="utf-8")
    divergentes = contratos.conferir(pasta, produtos)
    assert any("valido.core.cliente-value" in d for d in divergentes)
    assert any("produtos.csv" in d for d in divergentes)


def test_produtos_vem_da_v004():
    assert contratos.produtos_csv() == (
        "produto_id,modalidade\n1,consignado\n2,pessoal\n3,cartao\n"
    )


def test_repositorio_esta_em_dia_com_o_gerador():
    assert contratos.conferir() == []
