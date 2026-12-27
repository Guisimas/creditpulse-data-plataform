"""Caminho dos alertas de ponta a ponta, com falhas provocadas.

Redpanda e registro descartáveis, Postgres do `serving` (S001 a S003), o relay real lendo o tópico
e publicando num receptor falso do Event Grid, que entrega cada evento duas vezes (reentrega) a
duas instâncias da Function chamada como biblioteca, e um receptor falso do canal. Cenários:
reinício do relay com um resumo em formação, reentrega duplicada, resumo + complemento, alerta
antes do `espelho`, Event Grid fora, Discord fora e reenvio. Critério: zero pedido duplicado no
canal por `alerta_id` e por `resumo_id`.
"""

from __future__ import annotations

import io
import json
import queue
import re
import sys
import threading
import time
import uuid
from collections import Counter
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import psycopg
import pytest

from alert_relay.config import Config
from alert_relay.consumidor import Relay, config_consumidor, decodificador
from alert_relay.metricas import Metricas
from alert_relay.publicador import Publicador
from alert_relay.reenviar import montar
from db.tests.fixtures import dsn_papel

pytestmark = pytest.mark.lento

RAIZ = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(RAIZ / "functions" / "alertas"))
import discord  # noqa: E402
import envio  # noqa: E402

TOPICO = "credito.alerta.v1"
ESQUEMA = json.loads((RAIZ / "contracts" / "dominio" / f"{TOPICO}-value.avsc")
                     .read_text(encoding="utf-8"))
DIA = "2026-03-02"
T0 = datetime(2026, 3, 2, 12, 0, tzinfo=UTC)


# ---------------------------------------------------------------- infraestrutura


@pytest.fixture(scope="module")
def redpanda() -> Iterator[tuple[str, str]]:
    pytest.importorskip("docker")
    from confluent_kafka.admin import AdminClient, NewTopic
    from testcontainers.community.kafka import RedpandaContainer

    with RedpandaContainer("docker.redpanda.com/redpandadata/redpanda:v25.1.9") as rp:
        bootstrap, registro = rp.get_bootstrap_server(), rp.get_schema_registry_address()
        admin = AdminClient({"bootstrap.servers": bootstrap})

        def criar_topico() -> str:
            """Um tópico por teste (duas partições), para um teste não reler o outro."""
            nome = f"{TOPICO}.{uuid.uuid4().hex[:8]}"
            for futuro in admin.create_topics([NewTopic(nome, 2, 1)]).values():
                futuro.result(30)
            return nome

        yield bootstrap, registro, criar_topico


class Produtor:
    def __init__(self, bootstrap: str, registro: str, topico: str) -> None:
        import fastavro
        from confluent_kafka import Producer
        from confluent_kafka.schema_registry import Schema, SchemaRegistryClient

        self._fastavro = fastavro
        self.topico = topico
        cliente = SchemaRegistryClient({"url": registro})
        self.schema_id = cliente.register_schema(f"{topico}-value",
                                                 Schema(json.dumps(ESQUEMA), "AVRO"))
        self.parseado = fastavro.parse_schema(ESQUEMA)
        self.produtor = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True})

    def enviar(self, alerta: dict) -> None:
        saida = io.BytesIO()
        saida.write(b"\x00" + self.schema_id.to_bytes(4, "big"))
        self._fastavro.schemaless_writer(saida, self.parseado, alerta)
        self.produtor.produce(self.topico, key=alerta["alerta_id"].encode(), value=saida.getvalue())
        self.produtor.flush(10)


def _velocity(segundo: int = 0) -> dict:
    return {"alerta_id": str(uuid.uuid4()), "tipo": "VELOCITY_CHECK", "severidade": "ATENCAO",
            "entidade_tipo": "cpf", "entidade_id": "***.456.789-**",
            "descricao": "6 propostas em 10 min", "metricas": {"qtd_propostas": "6"},
            "versao_regra": "velocity-v1", "janela_inicio": T0 - timedelta(minutes=10),
            "janela_fim": T0, "detectado_em": T0 + timedelta(seconds=segundo)}


def _faixa(contrato: int, dia: str = DIA) -> dict:
    return {"alerta_id": str(uuid.uuid4()), "tipo": "FAIXA_ATRASO", "severidade": "CRITICO",
            "entidade_tipo": "contrato", "entidade_id": str(contrato),
            "descricao": f"Contrato {contrato} entrou na faixa mais_90",
            "metricas": {"dias_atraso": "91", "saldo_devedor": f"{contrato}.00",
                         "faixa_anterior": "61_90", "data_referencia": dia},
            "versao_regra": "faixa-v1", "janela_inicio": None, "janela_fim": None,
            "detectado_em": T0}


def espelhar(admin: psycopg.Connection, alerta: dict) -> None:
    """O que o job `espelho` faz: grava o alerta no `serving` como `pendente`."""
    admin.execute(
        "INSERT INTO serving.alerta (alerta_id, tipo, severidade, entidade_tipo, entidade_id, "
        "descricao, metricas, versao_regra, janela_inicio, janela_fim, detectado_em) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        [alerta["alerta_id"], alerta["tipo"], alerta["severidade"], alerta["entidade_tipo"],
         alerta["entidade_id"], alerta["descricao"], json.dumps(alerta["metricas"]),
         alerta["versao_regra"], alerta["janela_inicio"], alerta["janela_fim"],
         alerta["detectado_em"]],
    )


class Canal:
    """Receptor falso do webhook: conta os pedidos pelo identificador do rodapé."""

    def __init__(self) -> None:
        self.pedidos: Counter[str] = Counter()
        self.fora = False
        self._trava = threading.Lock()

    def __call__(self, corpo) -> discord.Resultado:
        rodape = corpo["embeds"][0]["footer"]["text"]
        chave = re.match(r"(alerta|resumo) ([0-9a-f-]{36})", rodape).group(0)
        with self._trava:
            self.pedidos[chave] += 1
            n = sum(self.pedidos.values())
        if self.fora:
            return discord.Resultado("falhou", 1, motivo="http_503")
        return discord.Resultado("enviado", 1, mensagem_id=str(10_000 + n),
                                 enviado_em=datetime.now(UTC))


class EventGrid:
    """Receptor falso: confirma a publicação e entrega cada evento duas vezes, em paralelo, a
    duas instâncias da Function; `LinhaAusente` volta para a fila (o Event Grid tenta de novo)."""

    def __init__(self, conectar, canal: Canal) -> None:
        self.conectar, self.canal = conectar, canal
        self.fila: queue.Queue = queue.Queue()
        self.publicados: list[dict] = []
        self.falhas_programadas = 0
        self.erros: list[BaseException] = []
        self._ativo = True
        self._trabalhadores = [threading.Thread(target=self._trabalhar, daemon=True)
                               for _ in range(2)]
        for t in self._trabalhadores:
            t.start()

    def enviar(self, corpos) -> None:
        if self.falhas_programadas:
            self.falhas_programadas -= 1
            raise ConnectionError("event grid fora")
        for corpo in corpos:
            self.publicados.append(corpo)
            self.fila.put(corpo)
            self.fila.put(corpo)  # reentrega duplicada

    def _trabalhar(self) -> None:
        while self._ativo:
            try:
                corpo = self.fila.get(timeout=0.2)
            except queue.Empty:
                continue
            try:
                envio.processar(corpo, self.conectar, self.canal, espera_s=2)
            except envio.LinhaAusente:
                time.sleep(0.5)
                self.fila.put(corpo)
            except BaseException as erro:  # noqa: BLE001 - registrado para o teste falhar
                self.erros.append(erro)
            finally:
                self.fila.task_done()

    def esperar(self, segundos: float = 60) -> None:
        limite = time.monotonic() + segundos
        while self.fila.unfinished_tasks and time.monotonic() < limite:
            time.sleep(0.1)
        assert not self.fila.unfinished_tasks, "entregas pendentes no Event Grid falso"
        assert not self.erros, self.erros

    def parar(self) -> None:
        self._ativo = False


class Instancia:
    """Um processo do relay: consumidor real do grupo, sem commit automático."""

    def __init__(self, amb: dict) -> None:
        from confluent_kafka import Consumer, TopicPartition

        topico, grade = amb["topico"], amb["grade"]
        self.consumidor = Consumer(config_consumidor(amb["bootstrap"], amb["grupo"]))
        self.consumidor.subscribe([topico])
        self.metricas = Metricas()
        self.publicador = Publicador(grade.enviar, dormir=lambda s: time.sleep(min(s, 0.2)),
                                     ao_publicar=self.metricas.publicou,
                                     ao_falhar=self.metricas.falhou)

        def confirmar(offsets: dict[int, int]) -> None:
            self.consumidor.commit(offsets=[TopicPartition(topico, p, o)
                                            for p, o in offsets.items()], asynchronous=False)

        self.relay = Relay(self.consumidor, decodificador(amb["registro"]), self.publicador,
                           confirmar, Config(topico=topico, silencio_s=3), self.metricas)

    def rodar(self, segundos: float) -> None:
        limite = time.monotonic() + segundos
        while time.monotonic() < limite:
            self.relay.passo(0.2)

    def rodar_ate(self, condicao, segundos: float = 60) -> None:
        limite = time.monotonic() + segundos
        while not condicao():
            assert time.monotonic() < limite, "condição não atingida a tempo"
            self.relay.passo(0.2)

    def matar(self) -> None:
        """Para sem publicar o buffer nem confirmar mais nada (o processo morreu)."""
        self.consumidor.close()


@pytest.fixture
def ambiente(redpanda, banco_serving):
    bootstrap, registro, criar_topico = redpanda
    topico = criar_topico()
    with psycopg.connect(banco_serving, autocommit=True) as admin:
        admin.execute("TRUNCATE serving.alerta, serving.resumo_envio")
        dsn = dsn_papel(banco_serving, "alerta_envio")
        canal = Canal()
        grade = EventGrid(lambda: psycopg.connect(dsn), canal)
        yield {"bootstrap": bootstrap, "registro": registro, "admin": admin, "canal": canal,
               "grade": grade, "produtor": Produtor(bootstrap, registro, topico), "topico": topico,
               "grupo": f"alert-relay-{uuid.uuid4().hex[:8]}"}
        grade.parar()


def _status(admin) -> Counter:
    return Counter(dict(admin.execute(
        "SELECT status_envio, count(*) FROM serving.alerta GROUP BY status_envio").fetchall()))


def _sem_duplicidade(canal: Canal) -> None:
    repetidos = {chave: n for chave, n in canal.pedidos.items() if n > 1}
    assert repetidos == {}, f"pedidos duplicados no canal: {repetidos}"


# ---------------------------------------------------------------- cenários


def test_reinicio_reentrega_complemento_e_alerta_antes_do_espelho(ambiente):
    admin, canal, grade, produtor = (ambiente[k] for k in ("admin", "canal", "grade",
                                                           "produtor"))
    rajadas = [_velocity(i) for i in range(3)]
    faixas = [_faixa(c) for c in range(1, 6)]
    for alerta in rajadas + faixas:
        if alerta is not rajadas[2]:
            espelhar(admin, alerta)  # a terceira rajada chega ao serving depois do relay
        produtor.enviar(alerta)

    primeira = Instancia(ambiente)
    primeira.rodar_ate(lambda: primeira.relay.buffer.qtd == 5
                       and len(grade.publicados) >= 3)
    # Reinício com o resumo em formação: o buffer se perde e é remontado pela releitura.
    primeira.matar()
    espelhar(admin, rajadas[2])

    segunda = Instancia(ambiente)
    segunda.rodar_ate(lambda: any(e["type"].endswith("resumo.v1") for e in grade.publicados))
    grade.esperar()

    # Mais entradas do mesmo dia depois do resumo: viram complemento.
    tardias = [_faixa(c) for c in (6, 7)]
    for alerta in tardias:
        espelhar(admin, alerta)
        produtor.enviar(alerta)
    segunda.rodar_ate(lambda: sum(e["type"].endswith("resumo.v1")
                                  for e in grade.publicados) >= 2)
    grade.esperar()
    segunda.rodar(2)
    grade.esperar()
    segunda.matar()

    _sem_duplicidade(canal)
    assert _status(admin) == Counter({"enviado": 10})
    for alerta in rajadas:
        assert canal.pedidos[f"alerta {alerta['alerta_id']}"] == 1
    resumos = admin.execute("SELECT complemento, qtd_contratos, status_envio "
                            "FROM serving.resumo_envio ORDER BY complemento").fetchall()
    assert resumos == [(0, 5, "enviado"), (1, 2, "enviado")]
    mensagens = admin.execute(
        "SELECT mensagem_id FROM serving.alerta WHERE tipo = 'VELOCITY_CHECK' UNION ALL "
        "SELECT mensagem_id FROM serving.resumo_envio").fetchall()
    assert len(mensagens) == len(set(mensagens)) == 5


def test_event_grid_fora_e_discord_fora_com_reenvio(ambiente):
    admin, canal, grade, produtor = (ambiente[k] for k in ("admin", "canal", "grade",
                                                           "produtor"))
    rajada, faixa = _velocity(), _faixa(42)
    for alerta in (rajada, faixa):
        espelhar(admin, alerta)
    canal.fora = True
    grade.falhas_programadas = 3  # o relay tenta de novo sem avançar o offset

    relay = Instancia(ambiente)
    produtor.enviar(rajada)
    produtor.enviar(faixa)
    relay.rodar_ate(lambda: len(grade.publicados) >= 2)
    grade.esperar()
    relay.rodar(1)
    relay.matar()
    assert relay.metricas.falhas._value.get() == 3
    assert _status(admin) == Counter({"falhou": 2})

    # Discord de volta: o reenvio por comando republica os dois, que saem uma única vez.
    canal.fora = False
    linhas = admin.execute(
        "SELECT alerta_id::TEXT, tipo, metricas, detectado_em, status_envio, motivo "
        "FROM serving.alerta WHERE status_envio = 'falhou'").fetchall()
    colunas = ("alerta_id", "tipo", "metricas", "detectado_em", "status_envio", "motivo")
    eventos = montar([dict(zip(colunas, linha, strict=True)) for linha in linhas])
    publicador = Publicador(grade.enviar)
    for evento in eventos:
        publicador.publicar(evento, reenvio=True)
    grade.esperar()
    assert _status(admin) == Counter({"enviado": 2})

    # Reentrega forçada de um já enviado: ignorada.
    for evento in eventos:
        publicador.publicar(evento, reenvio=True)
    grade.esperar()
    assert canal.pedidos[f"alerta {rajada['alerta_id']}"] == 2  # a falha e o reenvio
    resumo_ids = [r[0] for r in admin.execute(
        "SELECT resumo_id::TEXT FROM serving.resumo_envio ORDER BY complemento").fetchall()]
    assert [canal.pedidos[f"resumo {r}"] for r in resumo_ids] == [1, 1]  # falhou e reenviado
    enviados = admin.execute("SELECT count(*) FROM serving.resumo_envio "
                             "WHERE status_envio = 'enviado'").fetchone()[0]
    assert enviados == 1
