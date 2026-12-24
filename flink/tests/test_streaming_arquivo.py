"""Integração do arquivo: Parquet local (`file://`) contra os tópicos validados.

Pilha descartável de `flink/tests/conftest.py`, com `ARQUIVO_URI=file:///tmp/arquivo` no lugar do
ADLS. Os testes rodam em ordem: o retrato arquivado bate com os tópicos; depois um trecho ao vivo,
com o taskmanager reiniciado no meio, continua sem perder nem duplicar linha.
"""

from __future__ import annotations

import io
import tarfile
from pathlib import Path

import pytest

from flink import arquivo
from flink.falhas import KafkaReal
from flink.tests.conftest import esperar_ate, executar_sql

pytestmark = pytest.mark.lento

JOBS = ["validador", "arquivamento"]
NO_CONTAINER = "/tmp/arquivo"


@pytest.fixture(scope="module")
def s(streaming):
    return streaming(JOBS)


def _copiar_arquivo(s, destino: Path) -> Path:
    """Copia `/tmp/arquivo` de dentro do taskmanager (quem grava os arquivos)."""
    bruto, _ = s.taskmanager.get_wrapped_container().get_archive(NO_CONTAINER)
    with tarfile.open(fileobj=io.BytesIO(b"".join(bruto))) as tar:
        tar.extractall(destino, filter="data")
    return destino / Path(NO_CONTAINER).name


def _comparado(s, destino: Path) -> dict:
    valores, _ = arquivo.ler_topicos(s.captura.bootstrap)
    try:
        raiz = _copiar_arquivo(s, destino)
    except Exception as erro:  # nada gravado ainda: /tmp/arquivo não existe
        if "Not Found" not in str(erro) and "404" not in str(erro):
            raise
        raiz = destino
    contagens = arquivo.contagens_local(raiz)
    sessoes = {sid for c in contagens.values() for sid in c}
    return arquivo.comparar(arquivo.filtrar(contagens, sessoes), arquivo.contar_mensagens(valores))


def _jobs(s) -> list:
    """Estado de cada job e, se não estiver RUNNING, a causa raiz (diagnóstico da falha)."""
    api = s.api()
    saida = []
    for j in api.jobs():
        item = {"job": j.get("name"), "estado": j.get("state")}
        if j.get("state") != "RUNNING":
            item["causa"] = api.causa_raiz(j["jid"])
        else:
            excecoes = api._pedir("GET", f"/jobs/{j['jid']}/exceptions") or {}
            raiz = (excecoes.get("root-exception") or "")[:600]
            if raiz:
                item["ultima_excecao"] = raiz
        saida.append(item)
    return saida


def _esperar_igual(s, tmp_path_factory, timeout_s: float = 600) -> dict:
    ultimo: dict = {}

    def bate() -> bool:
        ultimo.clear()
        ultimo.update(_comparado(s, tmp_path_factory.mktemp("arq")))
        return all(v["diferenca"] == 0 for v in ultimo.values()) and ultimo["contrato"][
            "mensagens"] > 0

    try:
        esperar_ate(bate, timeout_s=timeout_s, passo_s=15)
    except TimeoutError:
        raise AssertionError(f"arquivo × tópicos não bateu: {ultimo}; jobs: {_jobs(s)}") from None
    return ultimo


def test_retrato_arquivado_bate_com_os_topicos_validados(s, tmp_path_factory):
    comparado = _esperar_igual(s, tmp_path_factory)
    assert comparado["cliente"]["linhas"] > 0
    # Cada partição confirmada recebe o _SUCCESS (2 min depois do commit da partição).
    particoes: list[str] = []

    def todas_com_success() -> bool:
        raiz = _copiar_arquivo(s, tmp_path_factory.mktemp("arq"))
        pasta = raiz / "historico" / "cdc" / "contrato"
        particoes[:] = sorted(p.name for p in pasta.iterdir() if p.is_dir())
        return bool(particoes) and all((pasta / p / "_SUCCESS").exists() for p in particoes)

    esperar_ate(todas_com_success, timeout_s=300, passo_s=15)
    assert all(p.startswith("data=") for p in particoes)


def test_trecho_ao_vivo_com_reinicio_do_taskmanager_nao_perde_nem_duplica(s, tmp_path_factory):
    ids = [r[0] for r in executar_sql(
        s.captura.dsn_admin,
        "SELECT contrato_id FROM core.contrato WHERE status = 'ativo' ORDER BY contrato_id "
        "LIMIT 40")]
    for i, contrato_id in enumerate(ids):
        executar_sql(s.captura.dsn_admin,
                     "UPDATE core.contrato SET saldo_devedor = saldo_devedor - 1 "
                     "WHERE contrato_id = %s", contrato_id)
        if i == len(ids) // 2:
            # Falha no meio do trecho: o Flink retoma do último checkpoint.
            s.taskmanager.get_wrapped_container().restart()
    kafka = KafkaReal(s.captura.bootstrap)
    esperar_ate(lambda: sum(1 for m in kafka.ler("valido.core.contrato") if m.valor) > 0,
                timeout_s=60)
    comparado = _esperar_igual(s, tmp_path_factory, timeout_s=900)
    assert comparado["contrato"]["diferenca"] == 0
