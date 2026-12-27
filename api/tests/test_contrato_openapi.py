"""O OpenAPI gerado é igual ao versionado em `contracts/api/openapi.json`."""

from __future__ import annotations

import json

from api import contrato


def test_openapi_igual_ao_versionado():
    assert contrato.ARQUIVO.exists(), "rode `make api-contrato` para gerar o contrato"
    versionado = contrato.ARQUIVO.read_text(encoding="utf-8")
    assert contrato.texto(contrato.gerar()) == versionado, (
        "o OpenAPI mudou: se foi de propósito, rode `make api-contrato` e revise o diff")


def test_contrato_tem_as_rotas_e_a_chave():
    documento = json.loads(contrato.ARQUIVO.read_text(encoding="utf-8"))
    assert set(documento["paths"]) == {"/v1/clientes/{cliente_id}/risco",
                                       "/v1/contratos/{contrato_id}", "/v1/carteira",
                                       "/v1/alertas", "/health"}
    assert documento["components"]["securitySchemes"]["APIKeyHeader"]["name"] == "X-API-Key"
    for caminho, operacoes in documento["paths"].items():
        if caminho.startswith("/v1/"):
            respostas = operacoes["get"]["responses"]
            assert {"200", "401", "422", "503"} <= set(respostas), caminho


def test_conferir_detecta_divergencia(monkeypatch, tmp_path):
    arquivo = tmp_path / "openapi.json"
    arquivo.write_text("{}\n", encoding="utf-8")
    monkeypatch.setattr(contrato, "ARQUIVO", arquivo)
    monkeypatch.setattr(contrato, "RAIZ", tmp_path)
    assert contrato.main(["--conferir"]) == 1
    assert contrato.main(["--gerar"]) == 0
    assert contrato.main(["--conferir"]) == 0
