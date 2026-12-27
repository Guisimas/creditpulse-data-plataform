"""Laço do relay: lê `credito.alerta.v1`, separa, publica e só então confirma o offset.

Grupo `alert-relay`, `isolation.level = read_committed`, sem commit automático. O offset
confirmado de cada partição nunca passa do alerta mais antigo ainda em buffer: um reinício relê e
remonta o que faltava. Uma releitura pode publicar de novo um evento já publicado; quem impede a
mensagem duplicada é a Function.
"""

from __future__ import annotations

import io
import json
import time
from collections.abc import Callable
from typing import Any, Protocol

from alert_relay.buffer import Buffer, Evento, Lido
from alert_relay.config import Config
from alert_relay.log_json import Log
from alert_relay.metricas import Metricas
from alert_relay.publicador import Publicador

log = Log()


class Mensagem(Protocol):
    def error(self) -> Any: ...
    def value(self) -> bytes | None: ...
    def partition(self) -> int: ...
    def offset(self) -> int: ...


class Consumidor(Protocol):
    def poll(self, timeout: float) -> Mensagem | None: ...
    def commit(self, offsets: list[Any], asynchronous: bool) -> Any: ...


Decodificar = Callable[[bytes], dict[str, Any]]
Confirmar = Callable[[dict[int, int]], None]


class Relay:
    def __init__(
        self,
        consumidor: Consumidor,
        decodificar: Decodificar,
        publicador: Publicador,
        confirmar: Confirmar,
        config: Config,
        metricas: Metricas,
        relogio: Callable[[], float] = time.monotonic,
    ) -> None:
        self.consumidor = consumidor
        self.decodificar = decodificar
        self.publicador = publicador
        self.confirmar = confirmar
        self.config = config
        self.metricas = metricas
        self.relogio = relogio
        self.buffer = Buffer(config.silencio_s, config.max_alertas)
        self.confirmado: dict[int, int] = {}
        self.ativo = True

    def passo(self, timeout: float = 0.5) -> bool:
        """Uma leitura, as publicações que ela libera e a confirmação. False se o relay parou."""
        msg = self.consumidor.poll(timeout)
        agora = self.relogio()
        eventos: list[Evento] = []
        if msg is not None:
            if msg.error():
                log.aviso("erro_leitura", str(msg.error())[:300])
            elif msg.value() is not None:
                eventos += self._ler(msg, agora)
        eventos += self.buffer.vencidos(agora)
        for evento in eventos:
            if not self.publicador.publicar(evento):
                return False
        self._atualizar_metricas(agora)
        self._confirmar()
        return True

    def _ler(self, msg: Mensagem, agora: float) -> list[Evento]:
        try:
            valor = self.decodificar(msg.value())
        except Exception as erro:  # noqa: BLE001 - mensagem ilegível não pode parar o relay
            log.erro("alerta_ilegivel", f"{type(erro).__name__}: {erro}"[:300],
                     particao=msg.partition(), offset=msg.offset())
            return []
        self.metricas.lidos.labels(tipo=str(valor.get("tipo"))).inc()
        return self.buffer.receber(Lido(valor, msg.partition(), msg.offset()), agora)

    def _confirmar(self) -> None:
        alvo = {p: o for p, o in self.buffer.confirmaveis().items()
                if o > self.confirmado.get(p, -1)}
        if alvo:
            self.confirmar(alvo)
            self.confirmado.update(alvo)

    def _atualizar_metricas(self, agora: float) -> None:
        self.metricas.buffer.set(self.buffer.qtd)
        self.metricas.buffer_idade.set(self.buffer.idade_s(agora))

    def revogadas(self, particoes: list[int]) -> None:
        self.buffer.esquecer_particoes(particoes)
        for particao in particoes:
            self.confirmado.pop(particao, None)
        log.info("particoes_revogadas", particoes=particoes)

    def rodar(self) -> None:
        self.metricas.consumidor_ativo = True
        log.info("relay_pronto", topico=self.config.topico, grupo=self.config.grupo)
        try:
            while self.ativo and self.passo():
                pass
        finally:
            self.metricas.consumidor_ativo = False


# ---------------------------------------------------------------- Kafka e registro reais


def config_consumidor(bootstrap: str, grupo: str) -> dict[str, Any]:
    return {
        "bootstrap.servers": bootstrap,
        "group.id": grupo,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "isolation.level": "read_committed",
        "client.id": "alert-relay",
    }


def decodificador(url_registro: str) -> Decodificar:
    """Avro com o byte mágico e o id do esquema do registro (os esquemas ficam em cache)."""
    import fastavro
    from confluent_kafka.schema_registry import SchemaRegistryClient

    cliente = SchemaRegistryClient({"url": url_registro})
    esquemas: dict[int, Any] = {}

    def decodificar(dados: bytes) -> dict[str, Any]:
        if len(dados) < 5 or dados[0] != 0:
            raise ValueError("mensagem sem o byte mágico do registro")
        schema_id = int.from_bytes(dados[1:5], "big")
        if schema_id not in esquemas:
            esquema = json.loads(cliente.get_schema(schema_id).schema_str)
            esquemas[schema_id] = fastavro.parse_schema(esquema)
        return fastavro.schemaless_reader(io.BytesIO(dados[5:]), esquemas[schema_id], None)

    return decodificar


def esperar_topico(consumidor: Any, topico: str, espera_s: float,
                   dormir: Callable[[float], None] = time.sleep) -> bool:
    inicio = time.monotonic()
    avisou = False
    while time.monotonic() - inicio < espera_s:
        try:
            if topico in consumidor.list_topics(timeout=5).topics:
                return True
        except Exception as erro:  # noqa: BLE001 - corretor ainda subindo
            if not avisou:
                log.info("aguardando_topico", topico=topico, erro=type(erro).__name__)
                avisou = True
        else:
            if not avisou:
                log.info("aguardando_topico", topico=topico)
                avisou = True
        dormir(2)
    return False


def esperar_registro(url: str, espera_s: float,
                     dormir: Callable[[float], None] = time.sleep) -> bool:
    import urllib.request

    inicio = time.monotonic()
    while time.monotonic() - inicio < espera_s:
        try:
            with urllib.request.urlopen(f"{url.rstrip('/')}/subjects", timeout=5):
                return True
        except OSError:
            log.info("aguardando_registro", url=url)
            dormir(2)
    return False


def atraso_leitura(consumidor: Any, topico: str, confirmado: dict[int, int],
                   metricas: Metricas) -> None:
    from confluent_kafka import TopicPartition

    for particao in consumidor.assignment():
        try:
            _baixo, alto = consumidor.get_watermark_offsets(TopicPartition(topico,
                                                                           particao.partition),
                                                            timeout=5, cached=False)
        except Exception:  # noqa: BLE001 - medição é só informativa
            continue
        base = confirmado.get(particao.partition, _baixo)
        metricas.atraso.labels(particao=str(particao.partition)).set(max(alto - base, 0))
