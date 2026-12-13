"""Checagem dos contratos (research C9).

Os casos sem compatibilidade (formato, removido, base ausente, diff de campos) rodam sem Docker.
Os de compatibilidade usam um Redpanda descartável (marcador `lento`) e um repositório git
temporário com a mesma estrutura de `contracts/`.
"""

from __future__ import annotations

import subprocess
from collections.abc import Iterator
from pathlib import Path

import pytest

from contracts import convencoes as c
from contracts.checar import checar, diff_campos

SUBJECT_DOMINIO = "credito.alerta.v1-value"
SUBJECT_CDC = "cdc.core.contrato-value"


def _registro(campos: list[dict]) -> dict:
    return {"type": "record", "name": "Evento", "namespace": "teste", "fields": campos}


V1 = _registro([{"name": "id", "type": "long"}, {"name": "valor", "type": "string"}])


def _git(raiz: Path, *args: str) -> str:
    return subprocess.run(["git", *args], cwd=raiz, check=True, capture_output=True,
                          text=True).stdout


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    _git(tmp_path, "init", "-q", "-b", "main")
    _git(tmp_path, "config", "user.email", "teste@example.com")
    _git(tmp_path, "config", "user.name", "Teste")
    (tmp_path / "contracts" / "cdc").mkdir(parents=True)
    (tmp_path / "contracts" / "dominio").mkdir(parents=True)
    return tmp_path


def _escrever(repo: Path, subject: str, schema) -> Path:
    caminho = c.arquivo(subject, repo / "contracts")
    caminho.write_text(c.canonico(schema), encoding="utf-8")
    return caminho


def _commit(repo: Path, mensagem: str = "v") -> str:
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "-m", mensagem)
    return _git(repo, "rev-parse", "HEAD").strip()


def _rodar(repo: Path, base: str | None, registro: str | None = None) -> int:
    return checar(base, repo / "contracts", registro_url=registro or "http://127.0.0.1:9",
                  raiz=repo)


# ------------------------------------------------------------------ sem Docker


def test_diff_aponta_removido_sem_default_e_tipo():
    novo = _registro([{"name": "id", "type": "int"}, {"name": "extra", "type": "string"}])
    assert diff_campos(V1, novo) == [
        "campo `Evento.extra` adicionado sem `default`",
        "campo `Evento.id` mudou de tipo",
        "campo `Evento.valor` removido",
    ]


def test_diff_ignora_campo_novo_com_default():
    novo = _registro(V1["fields"] + [{"name": "x", "type": ["null", "string"], "default": None}])
    assert diff_campos(V1, novo) == []


def test_contrato_malformado_fica_vermelho_sem_base(repo):
    (repo / "contracts" / "dominio" / f"{SUBJECT_DOMINIO}.avsc").write_text(
        '{"type": "record", "name": "X", "fields": [{"name": "a", "type": "naoexiste"}]}',
        encoding="utf-8",
    )
    assert _rodar(repo, None) == 1


def test_nome_de_subject_desconhecido_fica_vermelho(repo):
    (repo / "contracts" / "dominio" / "outro.topico-value.avsc").write_text('"long"',
                                                                            encoding="utf-8")
    assert _rodar(repo, None) == 1


def test_sem_base_so_valida_formato(repo):
    _escrever(repo, SUBJECT_DOMINIO, V1)
    _commit(repo)
    assert _rodar(repo, None) == 0
    assert _rodar(repo, "0" * 40) == 0


def test_contrato_removido_ou_renomeado_fica_vermelho(repo):
    caminho = _escrever(repo, SUBJECT_DOMINIO, V1)
    base = _commit(repo)
    caminho.unlink()
    assert _rodar(repo, base) == 1


def test_campo_obrigatorio_removido_fica_vermelho_pela_politica(repo, capsys):
    """No Avro BACKWARD, remover campo é aceito; a política do projeto (princípio I) não aceita.
    Não precisa do registro: a violação é detectada antes."""
    _escrever(repo, SUBJECT_CDC, V1)
    base = _commit(repo)
    _escrever(repo, SUBJECT_CDC, _registro([V1["fields"][0]]))
    assert _rodar(repo, base) == 1
    saida = capsys.readouterr().out
    assert SUBJECT_CDC in saida and "BACKWARD" in saida
    assert "campo obrigatório `Evento.valor` removido" in saida


def test_campo_opcional_pode_sair(repo):
    com_opcional = _registro(V1["fields"] + [
        {"name": "extra", "type": ["null", "string"], "default": None}])
    _escrever(repo, SUBJECT_DOMINIO, com_opcional)
    base = _commit(repo)
    _escrever(repo, SUBJECT_DOMINIO, V1)
    # Sem violação da política, a decisão é do registro: aqui, inacessível → saída 2.
    assert _rodar(repo, base) == 2


def test_contrato_novo_so_precisa_ser_valido(repo):
    _escrever(repo, SUBJECT_DOMINIO, V1)
    base = _commit(repo)
    _escrever(repo, "credito.contrato.faixa_atraso.v1-key", "long")
    assert _rodar(repo, base) == 0


# ------------------------------------------------------------------ com registro descartável


@pytest.fixture(scope="module")
def registro_descartavel() -> Iterator[str]:
    pytest.importorskip("docker")
    from testcontainers.community.kafka import RedpandaContainer

    with RedpandaContainer("docker.redpanda.com/redpandadata/redpanda:v25.1.9") as rp:
        yield rp.get_schema_registry_address()


@pytest.mark.lento
def test_compativel_passa(repo, registro_descartavel):
    _escrever(repo, SUBJECT_CDC, V1)
    base = _commit(repo)
    _escrever(repo, SUBJECT_CDC, _registro(
        V1["fields"] + [{"name": "novo", "type": ["null", "string"], "default": None}]))
    assert _rodar(repo, base, registro_descartavel) == 0


@pytest.mark.lento
def test_campo_novo_obrigatorio_falha_com_campo_e_regra(repo, registro_descartavel, capsys):
    """Campo novo sem default: o registro recusa (BACKWARD) e a mensagem aponta o campo."""
    _escrever(repo, SUBJECT_CDC, V1)
    base = _commit(repo)
    _escrever(repo, SUBJECT_CDC, _registro(V1["fields"] + [{"name": "novo", "type": "string"}]))
    assert _rodar(repo, base, registro_descartavel) == 1
    saida = capsys.readouterr().out
    assert SUBJECT_CDC in saida and "BACKWARD" in saida and "`Evento.novo`" in saida


@pytest.mark.lento
def test_campo_novo_sem_default_falha(repo, registro_descartavel):
    _escrever(repo, SUBJECT_DOMINIO, V1)
    base = _commit(repo)
    _escrever(repo, SUBJECT_DOMINIO, _registro(V1["fields"] + [{"name": "x", "type": "long"}]))
    assert _rodar(repo, base, registro_descartavel) == 1


@pytest.mark.lento
def test_transitivo_compara_com_todas_as_versoes(repo, registro_descartavel):
    """v1 (`valor` texto) → v2 (sem `valor`) → v3 (`valor` long com default): a v3 é compatível
    com a v2 (campo novo com default), mas não com a v1 (tipo mudou). Só o BACKWARD_TRANSITIVE
    dos domínios pega."""
    _escrever(repo, SUBJECT_DOMINIO, V1)
    _commit(repo, "v1")
    _escrever(repo, SUBJECT_DOMINIO, _registro([V1["fields"][0]]))
    base = _commit(repo, "v2")
    v3 = _registro([V1["fields"][0], {"name": "valor", "type": "long", "default": 0}])
    _escrever(repo, SUBJECT_DOMINIO, v3)
    assert _rodar(repo, base, registro_descartavel) == 1
    # O mesmo histórico num subject de captura (BACKWARD simples) passa.
    for i, schema in enumerate((V1, _registro([V1["fields"][0]]))):
        _escrever(repo, SUBJECT_CDC, schema)
        base_cdc = _commit(repo, f"cdc v{i + 1}")
    _escrever(repo, SUBJECT_CDC, v3)
    _escrever(repo, SUBJECT_DOMINIO, _registro([V1["fields"][0]]))  # desfaz a mudança anterior
    assert _rodar(repo, base_cdc, registro_descartavel) == 0
