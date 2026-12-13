"""Contratos de domínio: campos, tipos, enums e defaults da seção 5 do PRD (data-model.md, 2.4)."""

from __future__ import annotations

import json

import fastavro
import pytest

from contracts import convencoes as c

FAIXA = c.PASTA / "dominio" / "credito.contrato.faixa_atraso.v1-value.avsc"
ALERTA = c.PASTA / "dominio" / "credito.alerta.v1-value.avsc"


def _schema(caminho):
    return json.loads(caminho.read_text(encoding="utf-8"))


def _campos(caminho) -> dict[str, dict]:
    return {f["name"]: f for f in _schema(caminho)["fields"]}


@pytest.mark.parametrize("caminho", sorted((c.PASTA / "dominio").glob("*.avsc")))
def test_todos_sao_avro_valido_e_canonico(caminho):
    fastavro.parse_schema(_schema(caminho))
    assert caminho.read_text(encoding="utf-8") == c.canonico(_schema(caminho))


def test_chaves():
    assert _schema(c.PASTA / "dominio" / "credito.contrato.faixa_atraso.v1-key.avsc") == "long"
    assert _schema(c.PASTA / "dominio" / "credito.alerta.v1-key.avsc") == "string"


def test_faixa_atraso_campos_e_tipos():
    campos = _campos(FAIXA)
    assert list(campos) == [
        "evento_id", "contrato_id", "cliente_id", "modalidade", "uf", "safra", "faixa_anterior",
        "faixa_nova", "dias_atraso", "saldo_devedor", "data_referencia", "processado_em",
    ]
    assert campos["evento_id"]["type"] == {"type": "string", "logicalType": "uuid"}
    assert "UUIDv5" in campos["evento_id"]["doc"]
    assert campos["contrato_id"]["type"] == "long" and campos["cliente_id"]["type"] == "long"
    assert campos["modalidade"]["type"]["symbols"] == ["pessoal", "consignado", "cartao"]
    assert campos["faixa_anterior"]["type"]["symbols"] == [
        "em_dia", "atraso_1_30", "atraso_31_60", "atraso_61_90", "mais_90",
    ]
    assert "1_30" in campos["faixa_anterior"]["type"]["doc"]  # rótulos do PRD documentados
    assert campos["faixa_nova"]["type"] == "Faixa"
    assert campos["dias_atraso"]["type"] == "int"
    assert campos["saldo_devedor"]["type"] == {
        "type": "bytes", "logicalType": "decimal", "precision": 12, "scale": 2,
    }
    assert campos["data_referencia"]["type"] == {"type": "int", "logicalType": "date"}
    assert campos["processado_em"]["type"] == {"type": "long", "logicalType": "timestamp-millis"}
    assert _schema(FAIXA)["namespace"] == "br.com.creditpulse.credito"


def test_alerta_campos_e_tipos():
    campos = _campos(ALERTA)
    assert list(campos) == [
        "alerta_id", "tipo", "severidade", "entidade_tipo", "entidade_id", "descricao",
        "metricas", "versao_regra", "janela_inicio", "janela_fim", "detectado_em",
    ]
    assert campos["alerta_id"]["type"] == {"type": "string", "logicalType": "uuid"}
    assert campos["tipo"]["type"]["symbols"] == ["FAIXA_ATRASO", "VELOCITY_CHECK", "CONCENTRACAO"]
    assert campos["severidade"]["type"]["symbols"] == ["INFO", "ATENCAO", "CRITICO"]
    assert campos["entidade_tipo"]["type"]["symbols"] == ["contrato", "cpf", "dispositivo",
                                                          "segmento"]
    assert "mascarado" in campos["entidade_id"]["doc"]
    assert campos["metricas"]["type"] == {"type": "map", "values": "string"}
    for janela in ("janela_inicio", "janela_fim"):
        assert campos[janela]["type"] == ["null", {"type": "long",
                                                    "logicalType": "timestamp-millis"}]
        assert campos[janela]["default"] is None
    assert campos["detectado_em"]["type"] == {"type": "long", "logicalType": "timestamp-millis"}


def test_um_evento_de_exemplo_serializa():
    import io
    import uuid
    from datetime import UTC, date, datetime
    from decimal import Decimal

    registro = {
        "evento_id": str(uuid.uuid5(uuid.NAMESPACE_URL, "1|2026-01-01|atraso_1_30")),
        "contrato_id": 1, "cliente_id": 2, "modalidade": "cartao", "uf": "SP",
        "safra": "2025-06", "faixa_anterior": "em_dia", "faixa_nova": "atraso_1_30",
        "dias_atraso": 3, "saldo_devedor": Decimal("1234.56"),
        "data_referencia": date(2026, 1, 1), "processado_em": datetime.now(UTC),
    }
    schema = fastavro.parse_schema(_schema(FAIXA))
    saida = io.BytesIO()
    fastavro.schemaless_writer(saida, schema, registro)
    saida.seek(0)
    lido = fastavro.schemaless_reader(saida, schema)
    assert lido["saldo_devedor"] == Decimal("1234.56")
