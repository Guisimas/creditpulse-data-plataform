"""Executor de migrações: ordem, registro, idempotência, atomicidade e checksum (FR-012, FR-013)."""

from __future__ import annotations

import shutil
import threading
from pathlib import Path

import psycopg
import pytest

from db import migrar as executor
from db.migrar import PASTA_PADRAO, ChecksumDivergente, descobrir, migrar, status


def _versoes_registradas(dsn: str) -> list[int]:
    with psycopg.connect(dsn) as conn:
        linhas = conn.execute("SELECT versao FROM public.migracao_aplicada ORDER BY versao")
        return [v for (v,) in linhas]


def test_aplica_todas_em_ordem_e_registra(banco_vazio):
    versoes_arquivos = [m.versao for m in descobrir(PASTA_PADRAO)]
    assert migrar(banco_vazio) == versoes_arquivos
    assert _versoes_registradas(banco_vazio) == versoes_arquivos


def test_segunda_execucao_nao_aplica_nada(banco_vazio):
    migrar(banco_vazio)
    with psycopg.connect(banco_vazio) as conn:
        antes = conn.execute(
            "SELECT count(*) FROM pg_class WHERE relnamespace = 'core'::regnamespace"
        ).fetchone()
    assert migrar(banco_vazio) == []
    with psycopg.connect(banco_vazio) as conn:
        depois = conn.execute(
            "SELECT count(*) FROM pg_class WHERE relnamespace = 'core'::regnamespace"
        ).fetchone()
    assert antes == depois


def test_migracao_quebrada_e_desfeita_por_inteiro(banco_vazio, tmp_path: Path):
    pasta = tmp_path / "migrations"
    shutil.copytree(PASTA_PADRAO, pasta)
    (pasta / "V999__quebrada.sql").write_text(
        "CREATE TABLE core.parcial (id INT);\nSELECT 1/0;\n", encoding="utf-8"
    )
    with pytest.raises(psycopg.errors.DivisionByZero):
        migrar(banco_vazio, pasta)
    with psycopg.connect(banco_vazio) as conn:
        assert conn.execute("SELECT to_regclass('core.parcial')").fetchone()[0] is None
    assert 999 not in _versoes_registradas(banco_vazio)
    assert 6 in _versoes_registradas(banco_vazio)  # as anteriores ficaram


def test_checksum_divergente_interrompe(banco_vazio, tmp_path: Path):
    pasta = tmp_path / "migrations"
    shutil.copytree(PASTA_PADRAO, pasta)
    migrar(banco_vazio, pasta)
    alvo = pasta / "V004__core_produto_carga.sql"
    alvo.write_text(alvo.read_text(encoding="utf-8") + "\n-- editada\n", encoding="utf-8")
    with pytest.raises(ChecksumDivergente):
        migrar(banco_vazio, pasta)
    situacoes = {linha["versao"]: linha["situacao"] for linha in status(banco_vazio, pasta)}
    assert situacoes[4] == "checksum_divergente"


def test_main_com_checksum_divergente_sai_com_1(banco_vazio, tmp_path: Path):
    pasta = tmp_path / "migrations"
    shutil.copytree(PASTA_PADRAO, pasta)
    migrar(banco_vazio, pasta)
    (pasta / "V001__core_schema_e_funcoes.sql").write_text("-- outra\n", encoding="utf-8")
    assert executor.main(["--dsn", banco_vazio, "--pasta", str(pasta)]) == 1


def test_main_sem_configuracao_sai_com_2(monkeypatch, tmp_path):
    monkeypatch.setattr("db.conexao.RAIZ", tmp_path)
    for chave in ("PG_HOST", "PG_ADMIN_SENHA"):
        monkeypatch.delenv(chave, raising=False)
    assert executor.main([]) == 2


def test_status_antes_e_depois(banco_vazio):
    assert {linha["situacao"] for linha in status(banco_vazio)} == {"pendente"}
    migrar(banco_vazio)
    assert {linha["situacao"] for linha in status(banco_vazio)} == {"aplicada"}


def test_execucoes_simultaneas_sao_serializadas(banco_vazio):
    resultados: list[list[int]] = []
    erros: list[BaseException] = []

    def rodar():
        try:
            resultados.append(migrar(banco_vazio))
        except BaseException as erro:  # noqa: BLE001
            erros.append(erro)

    threads = [threading.Thread(target=rodar) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not erros
    assert sorted(len(r) for r in resultados) == [0, len(descobrir(PASTA_PADRAO))]


def test_nome_fora_do_padrao_e_recusado(tmp_path: Path):
    (tmp_path / "001_sem_padrao.sql").write_text("SELECT 1;", encoding="utf-8")
    with pytest.raises(ValueError, match="padrão"):
        descobrir(tmp_path)


def test_ate_aplica_so_ate_a_versao_pedida(banco_vazio):
    """`--ate`: a preparação aplica a V007 e deixa a V008 para o teste da US4 (research C12)."""
    todas = [m.versao for m in descobrir(PASTA_PADRAO)]
    alvo = 7
    assert migrar(banco_vazio, ate=alvo) == [v for v in todas if v <= alvo]
    assert max(_versoes_registradas(banco_vazio)) == alvo
    # Uma segunda execução sem limite aplica o restante.
    assert migrar(banco_vazio) == [v for v in todas if v > alvo]


def test_ate_menor_que_a_ultima_aplicada_nao_desfaz_nada(banco_vazio):
    migrar(banco_vazio)
    antes = _versoes_registradas(banco_vazio)
    assert migrar(banco_vazio, ate=3) == []
    assert _versoes_registradas(banco_vazio) == antes


def test_main_aceita_ate(monkeypatch):
    chamadas = {}

    def falso(dsn, pasta, ate=None):
        chamadas.update(dsn=dsn, ate=ate)
        return []

    monkeypatch.setattr(executor, "migrar", falso)
    assert executor.main(["--dsn", "host=x", "--ate", "7"]) == 0
    assert chamadas == {"dsn": "host=x", "ate": 7}
