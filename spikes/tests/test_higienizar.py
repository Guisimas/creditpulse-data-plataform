import json

import pytest

from spikes import higienizar

EXEMPLOS = {
    "host_postgres": "srv-x1.postgres.database.azure.com",
    "host_adls": "cpspikeab12cd.dfs.core.windows.net",
    "host_blob": "cpspikeab12cd.blob.core.windows.net",
    "url_workspace": "https://dbc-1234abcd-5678.cloud.databricks.com/?o=7474652875819677",
    "ipv4": "conexão recusada por 203.0.113.45",
    "guid": "tenant 0f1e2d3c-4b5a-6978-8a9b-0c1d2e3f4a5b",
    "email": "alerta para pessoa.teste@example.com",
    "senha": "password=Sup3rS3cret!",
    "senha_json": '{"senha": "Sup3rS3cret!"}',
    "string_conexao": "postgresql://admin:segredo@srv/serving?sslmode=require",
    "jdbc": "jdbc:postgresql://srv:5432/serving",
    # Montado em tempo de execução: nenhum literal com formato de token no repositório.
    "token_databricks": "token " + "dapi" + "0123456789abcdef" * 2,
    "sas": "?sv=2024-11-04&sr=c&sp=rl&sig=AbCdEf%2Bgh%3D",
    "bearer": "Authorization: Bearer abc.def-ghi",
    "id_workspace": "workspace_id = 7474652875819677",
}
SEGREDOS = [
    "srv-x1",
    "cpspikeab12cd",
    "dbc-1234abcd",
    "7474652875819677",
    "203.0.113.45",
    "0f1e2d3c-4b5a",
    "pessoa.teste",
    "Sup3rS3cret",
    "segredo",
    "srv:5432",
    "dapi0123",
    "AbCdEf",
    "abc.def-ghi",
]


@pytest.mark.parametrize("nome", sorted(EXEMPLOS))
def test_cada_padrao_e_mascarado(nome):
    mascarado = higienizar.mascarar(EXEMPLOS[nome])
    assert not any(segredo in mascarado for segredo in SEGREDOS), mascarado
    assert higienizar.encontrar_sensiveis(mascarado) == []


def test_veredito_contagens_tempos_e_erros_continuam_legiveis():
    texto = json.dumps(
        {
            "veredito": "aprovado",
            "linhas_lidas": 1000,
            "soma_valor": 123456.78,
            "latencia_s": 2.35,
            "inicio": "2026-12-10T12:00:00Z",
            "erro": 'FATAL: password authentication failed for user "databricks_spike"',
        }
    )
    assert higienizar.mascarar(texto) == texto


def test_processar_grava_versao_mascarada_e_manifesto(tmp_path):
    bruto = tmp_path / "evidencias" / "bruto"
    bruto.mkdir(parents=True)
    (bruto / "V1-exec1-consulta.json").write_text(
        '{"host": "srv-x1.postgres.database.azure.com", "linhas": 1}', encoding="utf-8"
    )
    (bruto / "P3-exec1-portal.png").write_bytes(b"\x89PNG")
    registros = tmp_path / "resultados"
    registros.mkdir()
    relatorio = higienizar.processar(bruto, tmp_path / "evidencias", registros)
    assert relatorio["falhas"] == []
    assert relatorio["capturas_para_revisar"] == ["P3-exec1-portal.png"]
    saida = (tmp_path / "evidencias" / "V1-exec1-consulta.json").read_text(encoding="utf-8")
    assert "srv-x1" not in saida and '"linhas": 1' in saida
    manifesto = json.loads((tmp_path / "evidencias" / "manifesto.json").read_text("utf-8"))
    assert manifesto[0]["execucao"] == "V1-escrita-serving#1"
    assert manifesto[0]["tipo"] == "saida_teste"
    assert manifesto[0]["higienizada"] is True


def test_processar_falha_se_registro_versionado_tem_segredo(tmp_path):
    bruto = tmp_path / "evidencias" / "bruto"
    bruto.mkdir(parents=True)
    registros = tmp_path / "resultados"
    registros.mkdir()
    (registros / "V1-escrita-serving.json").write_text('{"erro": "ip 10.1.2.3"}', "utf-8")
    relatorio = higienizar.processar(bruto, tmp_path / "evidencias", registros)
    assert relatorio["falhas"]
