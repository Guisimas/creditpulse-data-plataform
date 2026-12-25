"""Pilha de captura descartável para os testes de integração.

Uma rede Testcontainers por sessão com:
- `postgres:16` com replicação lógica (alias `postgres`);
- Redpanda com registro de schemas e sem criação automática de tópicos (alias `redpanda`);
- a imagem do Kafka Connect construída de `docker/connect/`, com o config provider de variáveis.

O banco recebe as migrações até a V007 (a V008 fica para o teste de evolução do schema), os
papéis, o histórico reduzido do simulador, os tópicos de `connect/topicos.toml` e o conector
registrado a partir do mesmo `connect/creditpulse-cdc.json` versionado, trocando só o banco e o
`sslmode`.

Tudo marcado `lento`: precisa de Docker.
"""

from __future__ import annotations

import io
import socket
import threading
import time
import urllib.request
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import psycopg
import pytest
from psycopg.conninfo import make_conninfo

RAIZ = Path(__file__).resolve().parents[2]
IMAGEM_REDPANDA = "docker.redpanda.com/redpandadata/redpanda:v25.1.9"


def _porta_livre() -> int:
    with socket.socket() as s:
        s.bind(("", 0))
        return s.getsockname()[1]


def _esperar_http(url: str, timeout_s: float = 240) -> None:
    limite = time.monotonic() + timeout_s
    while time.monotonic() < limite:
        try:
            with urllib.request.urlopen(url, timeout=5):
                return
        except OSError:
            time.sleep(2)
    raise TimeoutError(f"{url} não respondeu em {timeout_s:.0f} s")


@dataclass
class Pilha:
    dsn_admin: str
    dsn_debezium: str
    dsn_simulador: str
    banco: str
    bootstrap: str
    registro: str
    connect_url: str
    metricas_url: str
    postgres: Any
    redpanda: Any
    connect: Any

    def config_conector(self, **trocas: str) -> dict[str, str]:
        from connect.operar import carregar_config

        config = carregar_config()
        config.update({"database.dbname": self.banco, "database.sslmode": "disable"})
        config.update(trocas)
        return config

    def api(self):
        from connect.connect_api import Connect

        return Connect(self.connect_url)

    def esperar_connect(self) -> None:
        _esperar_http(f"{self.connect_url}/connectors")

    def reiniciar(self, servico: str, brusco: bool = False, pausa_s: float = 0) -> None:
        """Para (`stop`) ou mata (`kill`, SIGKILL) um contêiner e o religa depois de `pausa_s`.

        As portas do host são fixas (`with_bind_ports`), então DSNs e URLs continuam valendo.
        """
        alvo = getattr(self, servico).get_wrapped_container()
        if brusco:
            alvo.kill()
        else:
            alvo.stop(timeout=30)
        time.sleep(pausa_s)
        alvo.start()
        if servico == "connect":
            self.esperar_connect()
        elif servico == "redpanda":
            _esperar_http(f"{self.registro}/subjects")


@pytest.fixture(scope="session")
def pilha() -> Iterator[Pilha]:
    pytest.importorskip("docker")
    from testcontainers.community.postgres import PostgresContainer
    from testcontainers.core.container import DockerContainer
    from testcontainers.core.image import DockerImage
    from testcontainers.core.network import Network

    from db.migrar import migrar
    from db.tests.fixtures import SENHA_TESTE, dsn_papel, preparar_papeis

    porta_kafka, porta_pg, porta_registro, porta_connect, porta_jmx = (
        _porta_livre() for _ in range(5)
    )
    # A imagem fica no fim da sessão (`clean_up=False`): `flink/tests` sobe a sua própria pilha
    # com a mesma imagem, e apagá-la com o Connect da outra pilha ainda rodando dava erro 409 no
    # teardown (ADR 012, decisão 18). Ela é só cache de build.
    with Network() as rede, DockerImage(
        path=RAIZ / "docker" / "connect", tag="creditpulse/connect:teste", clean_up=False
    ) as imagem:
        postgres = (
            PostgresContainer("postgres:16", driver=None)
            .with_network(rede)
            .with_network_aliases("postgres")
            .with_bind_ports(5432, porta_pg)
            .with_command(
                "postgres -c wal_level=logical -c max_replication_slots=10 "
                "-c max_wal_senders=10 -c max_connections=200"
            )
        )
        redpanda = (
            DockerContainer(IMAGEM_REDPANDA)
            .with_network(rede)
            .with_network_aliases("redpanda")
            .with_bind_ports(porta_kafka, porta_kafka)
            .with_bind_ports(8081, porta_registro)
            .with_command(
                "redpanda start --mode=dev-container --smp=1 --memory=1G "
                f"--kafka-addr=internal://0.0.0.0:9092,externo://0.0.0.0:{porta_kafka} "
                "--advertise-kafka-addr=internal://redpanda:9092,"
                f"externo://localhost:{porta_kafka} "
                "--schema-registry-addr=0.0.0.0:8081 "
                "--set redpanda.auto_create_topics_enabled=false"
            )
        )
        with postgres as pg, redpanda as rp:
            registro = f"http://{rp.get_container_host_ip()}:{rp.get_exposed_port(8081)}"
            _esperar_http(f"{registro}/subjects")
            connect = (
                DockerContainer(str(imagem))
                .with_network(rede)
                .with_bind_ports(8083, porta_connect)
                .with_bind_ports(9404, porta_jmx)
                .with_envs(
                    BOOTSTRAP_SERVERS="redpanda:9092",
                    GROUP_ID="creditpulse-connect-teste",
                    CONFIG_STORAGE_TOPIC="_connect_configs",
                    OFFSET_STORAGE_TOPIC="_connect_offsets",
                    STATUS_STORAGE_TOPIC="_connect_status",
                    CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR="1",
                    CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR="1",
                    CONNECT_STATUS_STORAGE_REPLICATION_FACTOR="1",
                    HEAP_OPTS="-Xms256m -Xmx768m",
                    KAFKA_OPTS="-javaagent:/kafka/jmx/jmx_prometheus_javaagent.jar=9404:"
                    "/kafka/jmx/config.yml",
                    CONNECT_CONFIG_PROVIDERS="env",
                    CONNECT_CONFIG_PROVIDERS_ENV_CLASS=(
                        "org.apache.kafka.common.config.provider.EnvVarConfigProvider"
                    ),
                    CONNECT_CONFIG_PROVIDERS_ENV_PARAM_ALLOWLIST_PATTERN=(
                        "^(PG_HOST|PG_DEBEZIUM_SENHA)$"
                    ),
                    CONNECT_TOPIC_CREATION_ENABLE="false",
                    OFFSET_FLUSH_INTERVAL_MS="1000",
                    PG_HOST="postgres",
                    PG_DEBEZIUM_SENHA=SENHA_TESTE["debezium"],
                )
            )
            with connect as cn:
                dsn_admin = make_conninfo(
                    host=pg.get_container_host_ip(),
                    port=pg.get_exposed_port(5432),
                    user=pg.username,
                    password=pg.password,
                    dbname=pg.dbname,
                )
                migrar(dsn_admin, ate=7)
                preparar_papeis(dsn_admin)
                p = Pilha(
                    dsn_admin=dsn_admin,
                    dsn_debezium=dsn_papel(dsn_admin, "debezium"),
                    dsn_simulador=dsn_papel(dsn_admin, "simulador"),
                    banco=pg.dbname,
                    bootstrap=f"localhost:{porta_kafka}",
                    registro=registro,
                    connect_url=f"http://{cn.get_container_host_ip()}:{cn.get_exposed_port(8083)}",
                    metricas_url=(
                        f"http://{cn.get_container_host_ip()}:{cn.get_exposed_port(9404)}/metrics"
                    ),
                    postgres=pg,
                    redpanda=rp,
                    connect=cn,
                )
                p.esperar_connect()
                yield p


@pytest.fixture(scope="session")
def captura(pilha: Pilha) -> Pilha:
    """Histórico reduzido carregado, tópicos criados, contratos registrados e conector rodando."""
    from confluent_kafka.admin import AdminClient

    from connect import topicos
    from contracts.__main__ import registrar
    from contracts.registro import Registro
    from simulator.tests.conftest import carregar_reduzida

    carregar_reduzida(pilha.dsn_simulador, saida=io.StringIO())
    plano = topicos.sincronizar(AdminClient({"bootstrap.servers": pilha.bootstrap}),
                                topicos.carregar())
    assert not plano.erros
    registrar(Registro(pilha.registro))
    api = pilha.api()
    api.configurar(pilha.config_conector())
    api.esperar_rodando()
    esperar_retrato(pilha)
    return pilha


def esperar_retrato(pilha: Pilha, timeout_s: float = 600) -> None:
    from connect.operar import esperar_retrato as esperar

    esperar(pilha.metricas_url, timeout_s=timeout_s)


def simular_ao_vivo(pilha: Pilha, duracao_s: float) -> threading.Thread:
    """Roda o simulador ao vivo (dia simulado de 2 s) numa thread por `duracao_s`."""
    from simulator import ao_vivo
    from simulator.banco import Banco
    from simulator.log_json import Log
    from simulator.tests.conftest import config_reduzida_dict

    cfg = config_reduzida_dict()
    cfg["ao_vivo"]["segundos_por_dia"] = 2

    def rodar() -> None:
        banco = Banco(pilha.dsn_simulador, Log(io.StringIO()), espera_inicial_s=0.2)
        try:
            ao_vivo.executar(cfg, banco, banco.log, duracao_max_s=duracao_s)
        finally:
            banco.fechar()

    thread = threading.Thread(target=rodar, daemon=True)
    thread.start()
    return thread


def esperar_ate(condicao: Callable[[], bool], timeout_s: float = 120, passo_s: float = 1) -> None:
    limite = time.monotonic() + timeout_s
    while time.monotonic() < limite:
        if condicao():
            return
        time.sleep(passo_s)
    raise TimeoutError(f"condição não atendida em {timeout_s:.0f} s")


def executar_sql(dsn: str, comando: str, *params: Any) -> list[tuple]:
    with psycopg.connect(dsn, autocommit=True) as conn:
        cursor = conn.execute(comando, params)
        return cursor.fetchall() if cursor.description else []
