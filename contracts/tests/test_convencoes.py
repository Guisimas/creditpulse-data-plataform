"""Convenções dos contratos: subject ↔ arquivo ↔ regra."""

from __future__ import annotations

from pathlib import Path

import pytest

from connect.topicos import carregar
from contracts import convencoes as c


@pytest.mark.parametrize(
    ("subject", "regra"),
    [
        ("cdc.core.contrato-value", "BACKWARD"),
        ("cdc.monitoramento.sonda_latencia-key", "BACKWARD"),
        ("__debezium-heartbeat.cdc-value", "BACKWARD"),
        ("credito.alerta.v1-value", "BACKWARD_TRANSITIVE"),
        ("credito.contrato.faixa_atraso.v1-key", "BACKWARD_TRANSITIVE"),
        # Fase 3
        ("valido.core.contrato-value", "BACKWARD"),
        ("valido.core.calendario_operacional-key", "BACKWARD"),
        ("interno.posicao_contrato-value", "BACKWARD"),
    ],
)
def test_regra_por_prefixo(subject, regra):
    assert c.regra(subject) == regra


def test_prefixo_desconhecido_e_erro():
    with pytest.raises(ValueError):
        c.regra("outro.topico-value")


def test_subject_sem_sufixo_key_ou_value_e_erro():
    with pytest.raises(ValueError):
        c.regra("cdc.core.contrato")


def test_arquivo_e_subject_vao_e_voltam(tmp_path: Path):
    caminho = c.arquivo("credito.alerta.v1-value", tmp_path)
    assert caminho == tmp_path / "dominio" / "credito.alerta.v1-value.avsc"
    assert c.subject_de(caminho) == "credito.alerta.v1-value"
    esperado = tmp_path / "cdc" / "cdc.core.parcela-key.avsc"
    assert c.arquivo("cdc.core.parcela-key", tmp_path) == esperado
    assert c.arquivo("__debezium-heartbeat.cdc-key", tmp_path).parent.name == "cdc"
    assert c.arquivo("valido.core.parcela-value", tmp_path).parent.name == "valido"
    assert c.arquivo("interno.posicao_contrato-key", tmp_path).parent.name == "interno"
    assert c.grupo("valido.core.parcela-value") == "valido"
    assert c.grupo("interno.posicao_contrato-value") == "interno"


def test_subjects_esperados_saem_dos_topicos_com_schema():
    esperados = c.subjects_esperados(carregar())
    assert len(esperados) == 34  # 17 tópicos com schema × key/value (fases 2 e 3)
    assert "cdc.core.contrato-value" in esperados
    assert "credito.alerta.v1-key" in esperados
    novos = {s for s in esperados if s.startswith(("valido.", "interno."))}
    assert len(novos) == 14  # 7 tópicos da fase 3 × key/value
    assert {c.grupo(s) for s in novos} == {"valido", "interno"}
    assert not any(s.startswith("dlq.") for s in esperados)


def test_canonico_ordena_chaves_e_termina_com_quebra():
    texto = c.canonico({"b": 1, "a": {"d": 2, "c": 3}})
    assert texto == '{\n  "a": {\n    "c": 3,\n    "d": 2\n  },\n  "b": 1\n}\n'


class RegistroFalso:
    def __init__(self, schemas: dict[str, object]):
        self.schemas = schemas

    def subjects(self):
        return list(self.schemas)

    def ultimo(self, subject):
        return self.schemas[subject]


def _cdc_esperados() -> list[str]:
    return [s for s in c.subjects_esperados(carregar()) if c.grupo(s) == "cdc"]


def test_exportar_grava_json_canonico(tmp_path: Path):
    from contracts.__main__ import exportar

    schemas = {s: {"type": "record", "name": "R", "fields": [], "z": 1, "a": 2}
               for s in _cdc_esperados()}
    assert exportar(RegistroFalso(schemas), tmp_path) == 0
    arquivo = c.arquivo("cdc.core.contrato-value", tmp_path)
    texto = arquivo.read_text(encoding="utf-8")
    assert texto.endswith("}\n") and texto.index('"a"') < texto.index('"z"')
    assert len(list((tmp_path / "cdc").glob("*.avsc"))) == 16


def test_exportar_falha_com_subject_ausente(tmp_path: Path):
    from contracts.__main__ import exportar

    assert exportar(RegistroFalso({}), tmp_path) == 1


def test_conferir_igual_e_diferente(tmp_path: Path):
    from contracts.__main__ import conferir, exportar

    schemas = {s: {"type": "record", "name": "R", "fields": []} for s in _cdc_esperados()}
    exportar(RegistroFalso(schemas), tmp_path)
    assert conferir(RegistroFalso(schemas), tmp_path) == 0
    alterado = dict(schemas)
    alterado["cdc.core.parcela-value"] = {"type": "record", "name": "Outro", "fields": []}
    assert conferir(RegistroFalso(alterado), tmp_path) == 1
