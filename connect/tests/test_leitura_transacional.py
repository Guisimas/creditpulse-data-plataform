"""A leitura até o fim termina num tópico gravado em transação, cujo último offset é um marcador."""

from __future__ import annotations

import pytest

from connect.reconciliar import ler_topicos

pytestmark = pytest.mark.lento
ESQUEMA = '{"type": "record", "name": "Teste", "fields": [{"name": "id", "type": "int"}]}'


def test_leitura_termina_no_marcador_de_transacao(pilha):
    from confluent_kafka import Producer
    from confluent_kafka.admin import AdminClient, NewTopic
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from confluent_kafka.schema_registry.avro import AvroSerializer
    from confluent_kafka.serialization import MessageField, SerializationContext

    topico = "teste.leitura.transacional"
    admin = AdminClient({"bootstrap.servers": pilha.bootstrap})
    admin.create_topics([NewTopic(topico, 1, 1)])[topico].result(30)
    avro = AvroSerializer(SchemaRegistryClient({"url": pilha.registro}), ESQUEMA)
    produtor = Producer({"bootstrap.servers": pilha.bootstrap, "transactional.id": topico})
    produtor.init_transactions(30)
    for lote in ([1, 2], [3]):
        produtor.begin_transaction()
        for n in lote:
            produtor.produce(topico, key=avro(
                {"id": n}, SerializationContext(topico, MessageField.KEY)), value=avro(
                {"id": n}, SerializationContext(topico, MessageField.VALUE)))
        produtor.commit_transaction(30)

    lidos = list(ler_topicos([topico], pilha.bootstrap, pilha.registro, timeout_s=30))

    assert [v["id"] for _, _, v in lidos] == [1, 2, 3]
