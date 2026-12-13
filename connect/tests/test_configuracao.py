"""Contrato da configuração do conector (specs: contracts/conector-e-stack.md; research C1, C2)."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

from connect.topicos import carregar
from contracts import convencoes

ARQUIVO = Path(__file__).resolve().parents[1] / "creditpulse-cdc.json"
TABELAS_PRD = {
    "core.cliente", "core.proposta", "core.contrato", "core.parcela", "core.pagamento",
    "core.calendario_operacional",
}


@pytest.fixture(scope="module")
def config() -> dict[str, str]:
    return json.loads(ARQUIVO.read_text(encoding="utf-8"))


def test_sem_senha_literal(config):
    assert config["database.password"] == "${env:PG_DEBEZIUM_SENHA}"
    assert config["database.hostname"] == "${env:PG_HOST}"
    for chave, valor in config.items():
        if re.search(r"(?i)password|senha|secret", chave):
            assert valor.startswith("${env:"), chave


def test_todos_os_valores_sao_texto(config):
    assert all(isinstance(v, str) for v in config.values())


def test_tabelas_capturadas(config):
    tabelas = set(config["table.include.list"].split(","))
    assert tabelas == TABELAS_PRD | {"monitoramento.sonda_latencia"}
    assert "core.produto" not in tabelas
    assert "monitoramento.batimento" not in tabelas


@pytest.mark.parametrize(
    ("chave", "valor"),
    [
        ("plugin.name", "pgoutput"),
        ("publication.name", "creditpulse_pub"),
        ("publication.autocreate.mode", "disabled"),
        ("slot.name", "creditpulse_slot"),
        ("topic.prefix", "cdc"),
        ("snapshot.mode", "initial"),
        ("decimal.handling.mode", "precise"),
        ("tombstones.on.delete", "true"),
        ("heartbeat.interval.ms", "10000"),
        ("database.user", "debezium"),
        ("database.sslmode", "require"),
        ("key.converter", "io.confluent.connect.avro.AvroConverter"),
        ("value.converter", "io.confluent.connect.avro.AvroConverter"),
    ],
)
def test_parametros_obrigatorios(config, chave, valor):
    assert config[chave] == valor


def test_batimento_grava_so_na_tabela_de_batimento(config):
    consulta = config["heartbeat.action.query"]
    assert consulta.startswith("INSERT INTO monitoramento.batimento")
    assert "ON CONFLICT (id) DO UPDATE" in consulta


def _topicos_gerados(config) -> set[str]:
    prefixo = config["topic.prefix"]
    gerados = {f"{prefixo}.{t}" for t in config["table.include.list"].split(",")}
    return gerados | {f"__debezium-heartbeat.{prefixo}"}


def test_todo_topico_gerado_esta_no_toml(config):
    nomes = {t.nome for t in carregar()}
    assert _topicos_gerados(config) <= nomes


def test_todo_topico_com_schema_tem_contratos_no_repositorio():
    faltando = [
        s for s in convencoes.subjects_esperados(carregar())
        if not convencoes.arquivo(s).exists()
    ]
    assert faltando == []
