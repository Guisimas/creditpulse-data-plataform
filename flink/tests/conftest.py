"""Pilha de streaming descartável para os testes de integração.

Reusa a rede de `connect/tests/conftest.py` (Postgres com replicação lógica, Redpanda e Connect com
o histórico reduzido capturado) e acrescenta:
- o banco `serving` no mesmo Postgres, com as migrações S### e o `flink_writer` com login;
- o jobmanager e o taskmanager da imagem `creditpulse/flink` construída de `flink/Dockerfile`,
  com o arquivamento em `file:///tmp/arquivo` no lugar do ADLS (`ARQUIVO_URI`).

O fixture `streaming` devolve uma função que sobe uma lista de jobs pelo mesmo `flink.operar`
usado no `make streaming-up`; a lista cresce a cada história. Tudo marcado `lento`.
"""

from __future__ import annotations

import io
import tarfile
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

# Importadas aqui, as fixtures `pilha` e `captura` viram uma segunda definição: `flink/tests` sobe a
# sua própria pilha de captura, nova, sem o estado que os testes de `connect/tests` deixam (dados ao
# vivo, Connect derrubado e religado, V008). Os testes de streaming dependem disso (ADR 012,
# decisão 18).
from connect.tests.conftest import (  # noqa: F401  (fixtures reusadas pelo nome)
    Pilha,
    _esperar_http,
    _porta_livre,
    captura,
    esperar_ate,
    executar_sql,
    pilha,
)

RAIZ = Path(__file__).resolve().parents[2]
BANCO_SERVING = "serving"
ARQUIVO_URI = "file:///tmp/arquivo"


@dataclass
class Streaming:
    captura: Pilha
    dsn_serving_admin: str
    dsn_serving_flink: str
    flink_url: str
    jobmanager: Any
    taskmanager: Any

    def api(self):
        from flink.operar import Flink

        return Flink(self.flink_url)

    def jar(self, destino: Path) -> Path:
        """Copia o jar de dentro do jobmanager (o mesmo caminho que `flink.operar` usa)."""
        from flink.operar import JAR_NA_IMAGEM

        bruto, _ = self.jobmanager.get_wrapped_container().get_archive(JAR_NA_IMAGEM)
        with tarfile.open(fileobj=io.BytesIO(b"".join(bruto))) as tar:
            membro = tar.getmembers()[0]
            arquivo = destino / "creditpulse-flink.jar"
            arquivo.write_bytes(tar.extractfile(membro).read())
        return arquivo


def _preparar_serving(dsn_admin: str) -> tuple[str, str]:
    import psycopg

    from db.migrar import PASTA_SERVING, migrar
    from db.papeis import definir_senhas
    from db.tests.fixtures import SENHA_TESTE, trocar_banco

    with psycopg.connect(dsn_admin, autocommit=True) as conn:
        existe = conn.execute("SELECT 1 FROM pg_database WHERE datname = %s",
                              (BANCO_SERVING,)).fetchone()
        if not existe:
            conn.execute(f"CREATE DATABASE {BANCO_SERVING}")
    dsn = trocar_banco(dsn_admin, BANCO_SERVING)
    migrar(dsn, PASTA_SERVING)
    definir_senhas(dsn, {"flink_writer": SENHA_TESTE["flink_writer"]})
    dsn_flink = trocar_banco(dsn_admin, BANCO_SERVING, user="flink_writer",
                             password=SENHA_TESTE["flink_writer"])
    return dsn, dsn_flink


def _sysctls_do_compose() -> dict[str, int]:
    """Os mesmos tempos de keepalive do ambiente de verdade."""
    import yaml

    compose = yaml.safe_load((RAIZ / "docker-compose.yml").read_text(encoding="utf-8"))
    return compose["services"]["taskmanager"]["sysctls"]


@pytest.fixture(scope="session")
def pilha_flink(captura: Pilha) -> Iterator[Streaming]:  # noqa: F811
    from testcontainers.core.container import DockerContainer
    from testcontainers.core.image import DockerImage

    from db.tests.fixtures import SENHA_TESTE

    dsn_admin, dsn_flink = _preparar_serving(captura.dsn_admin)
    rede = captura.postgres._network
    porta_rest = _porta_livre()
    propriedades = "\n".join([
        "jobmanager.rpc.address: jobmanager",
        "jobmanager.memory.process.size: 1024m",
        "taskmanager.memory.process.size: 2560m",
        "taskmanager.numberOfTaskSlots: 12",
        "taskmanager.memory.managed.fraction: 0.4",
        "state.checkpoints.dir: file:///tmp/checkpoints",
        "state.savepoints.dir: file:///tmp/savepoints",
        # Somadas ao env.java.opts.all da imagem (os --add-opens do Java 17), sem substituí-lo.
        "env.java.opts.jobmanager: -Duser.timezone=UTC",
        "env.java.opts.taskmanager: -Duser.timezone=UTC",
    ])
    ambiente = {
        "FLINK_PROPERTIES": propriedades,
        "PG_HOST": "postgres",
        "PG_PORTA": "5432",
        "PG_BANCO_SERVING": BANCO_SERVING,
        "PG_SSLMODE": "disable",
        "PG_FLINK_SENHA": SENHA_TESTE["flink_writer"],
        "KAFKA_BOOTSTRAP": "redpanda:9092",
        "REGISTRO_SCHEMAS": "http://redpanda:8081",
        "ARQUIVO_URI": ARQUIVO_URI,
    }
    with DockerImage(path=RAIZ, dockerfile_path="flink/Dockerfile",
                     tag="creditpulse/flink:teste") as imagem:
        jobmanager = (
            DockerContainer(str(imagem)).with_network(rede).with_network_aliases("jobmanager")
            .with_bind_ports(8081, porta_rest).with_envs(**ambiente).with_command("jobmanager")
        )
        taskmanager = (
            DockerContainer(str(imagem)).with_network(rede).with_envs(**ambiente)
            .with_command("taskmanager").with_kwargs(sysctls=_sysctls_do_compose())
        )
        with jobmanager as jm:
            url = f"http://{jm.get_container_host_ip()}:{jm.get_exposed_port(8081)}"
            _esperar_http(f"{url}/overview")
            with taskmanager as tm:
                s = Streaming(captura, dsn_admin, dsn_flink, url, jm, tm)
                esperar_ate(lambda: s.api()._pedir("GET", "/taskmanagers")["taskmanagers"],
                            timeout_s=120)
                yield s


@pytest.fixture(scope="session")
def streaming(pilha_flink: Streaming, tmp_path_factory) -> Callable[[list[str]], Streaming]:
    """`streaming(["validador", "posicao"])` sobe os jobs pedidos (os já rodando ficam)."""
    from flink import operar

    pasta = tmp_path_factory.mktemp("jar")

    def subir(jobs: list[str]) -> Streaming:
        codigo = operar.submeter(pilha_flink.api(), jobs, lambda: pilha_flink.jar(pasta), {})
        assert codigo == 0, "algum job não chegou a RUNNING (veja o log job_falhou)"
        return pilha_flink

    return subir


def esperar_serving(dsn: str, consulta: str, esperado: Any, timeout_s: float = 120) -> None:
    """Espera uma consulta ao serving devolver `esperado` (a fila do Flink é assíncrona)."""
    ultimo: list[Any] = [None]

    def pronto() -> bool:
        linhas = executar_sql(dsn, consulta)
        ultimo[0] = linhas[0][0] if linhas else None
        return ultimo[0] == esperado

    try:
        esperar_ate(pronto, timeout_s=timeout_s)
    except TimeoutError:
        raise AssertionError(f"{consulta!r}: esperado {esperado!r}, último {ultimo[0]!r}") from None


__all__ = ["Streaming", "esperar_serving", "time"]


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item, call):
    """Guarda o resultado de cada fase do teste para o diagnóstico abaixo."""
    resultado = yield
    relatorio = resultado.get_result()
    setattr(item, f"rep_{relatorio.when}", relatorio)


@pytest.fixture(autouse=True)
def diagnostico_dos_jobs(request):
    """Num teste lento que falhou, imprime o estado, os reinícios e a causa raiz de cada job."""
    yield
    relatorio = getattr(request.node, "rep_call", None)
    if relatorio is None or not relatorio.failed or "pilha_flink" not in request.fixturenames:
        return
    s = request.getfixturevalue("pilha_flink")
    try:
        api = s.api()
        for j in api.jobs():
            detalhe = api._pedir("GET", f"/jobs/{j['jid']}") or {}
            excecoes = api._pedir("GET", f"/jobs/{j['jid']}/exceptions?maxExceptions=3") or {}
            historico = (excecoes.get("exceptionHistory") or {}).get("entries", [])
            from connect.connect_api import resumir_trace

            causas = [resumir_trace(h.get("stacktrace") or "", 1500) for h in historico[:2]]
            print(f"DIAGNOSTICO job={j.get('name')} estado={j.get('state')} "
                  f"reinicios={detalhe.get('job-restarts', detalhe.get('numRestarts'))} "
                  f"causas={causas}")
        _diagnostico_dos_vertices(api)
        logs = s.taskmanager.get_wrapped_container().logs(tail=4000).decode(errors="replace")
        erros = [linha[:600] for linha in logs.splitlines() if '"log.level":"ERROR"' in linha]
        for linha in erros[-15:]:
            print("DIAGNOSTICO tm", linha)
    except Exception as erro:  # noqa: BLE001  (o diagnóstico nunca derruba a sessão)
        print("DIAGNOSTICO indisponível:", erro)


# Watermark por entrada (operadores de duas entradas), contrapressão e ocupação de cada vértice.
_METRICAS_VERTICE = ("currentInputWatermark,currentInput1Watermark,currentInput2Watermark,"
                     "busyTimeMsPerSecond,backPressuredTimeMsPerSecond")


def _diagnostico_dos_vertices(api) -> None:
    """Por job ativo: métricas de cada vértice, checkpoints e threads de tarefa do taskmanager."""
    for j in api.jobs():
        if j.get("state") != "RUNNING":
            continue
        detalhe = api._pedir("GET", f"/jobs/{j['jid']}") or {}
        for v in detalhe.get("vertices", []):
            metricas = api._pedir(
                "GET", f"/jobs/{j['jid']}/vertices/{v['id']}/subtasks/metrics"
                f"?get={_METRICAS_VERTICE}&agg=min,max") or []
            resumo = {m["id"]: (m.get("min"), m.get("max")) for m in metricas}
            print(f"DIAGNOSTICO vertice job={j.get('name')} {v['name'][:70]} {resumo}")
        cps = api._pedir("GET", f"/jobs/{j['jid']}/checkpoints") or {}
        ultimo = ((cps.get("latest") or {}).get("completed") or {}).get("latest_ack_timestamp")
        print(f"DIAGNOSTICO checkpoints job={j.get('name')} {cps.get('counts')} ultimo={ultimo}")
    for tm in (api._pedir("GET", "/taskmanagers") or {}).get("taskmanagers", []):
        dump = api._pedir("GET", f"/taskmanagers/{tm['id']}/thread-dump") or {}
        for t in dump.get("threadInfos", []):
            texto = t.get("stringifiedThreadInfo", "")
            # Só as threads de tarefa (nome do operador), sem as do Netty, RocksDB etc.
            if " (1/" in t.get("threadName", "") or " (2/" in t.get("threadName", ""):
                print("DIAGNOSTICO thread", texto[:1500].replace("\n", " | "))
