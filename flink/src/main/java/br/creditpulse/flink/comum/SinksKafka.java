package br.creditpulse.flink.comum;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;

/**
 * Fontes e sinks Kafka dos jobs Java. Os tópicos de domínio ({@code credito.*}) são
 * gravados com transação (EXACTLY_ONCE, prefixo por job) e lidos com {@code read_committed}. Os
 * tópicos intermediários ({@code valido.*}, {@code interno.*}) usam AT_LEAST_ONCE: com transação, a
 * mensagem só fica visível no checkpoint (a cada 30 s), o que somaria até 30 s a cada salto e
 * estouraria o p95 de 15 s. A repetição depois de uma falha é absorvida pelo consumidor,
 * que ignora {@code lsn} já visto por chave, e pelos upserts do serving.
 */
public final class SinksKafka {

    /** O Redpanda aceita transações de até 15 min; o padrão do Flink (1 h) seria recusado. */
    public static final String TIMEOUT_TRANSACAO_MS = "600000";

    private SinksKafka() {}

    public static KafkaSink<MensagemKafka> sink(String job, DeliveryGuarantee garantia) {
        return KafkaSink.<MensagemKafka>builder()
                .setBootstrapServers(Ambiente.kafka())
                .setRecordSerializer(new Serializador())
                .setDeliveryGuarantee(garantia)
                .setTransactionalIdPrefix("creditpulse-" + job + "-" + garantia.name().toLowerCase())
                .setProperty("transaction.timeout.ms", TIMEOUT_TRANSACAO_MS)
                .setProperty("compression.type", "lz4")
                .build();
    }

    /** Fonte em bytes crus, com posição e cabeçalhos (validador). */
    public static KafkaSource<Bruto> fonteBytes(String job, List<String> topicos) {
        return KafkaSource.<Bruto>builder()
                .setBootstrapServers(Ambiente.kafka())
                .setTopics(topicos)
                .setGroupId("flink-" + job)
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                .setDeserializer(new DesserializadorBruto())
                .setProperty("partition.discovery.interval.ms", "60000")
                .build();
    }

    /** Copia uma {@link MensagemKafka} para o registro do produtor. */
    public static final class Serializador implements KafkaRecordSerializationSchema<MensagemKafka> {
        private static final long serialVersionUID = 1L;

        @Override
        public ProducerRecord<byte[], byte[]> serialize(MensagemKafka m,
                KafkaRecordSerializationSchema.KafkaSinkContext contexto, Long timestamp) {
            RecordHeaders cabecalhos = new RecordHeaders();
            for (Map.Entry<String, String> c : m.cabecalhos.entrySet()) {
                cabecalhos.add(new RecordHeader(c.getKey(),
                        c.getValue() == null ? null : c.getValue().getBytes(StandardCharsets.UTF_8)));
            }
            return new ProducerRecord<>(m.topico, null, null, m.chave, m.valor, cabecalhos);
        }
    }

    /** Bytes crus de cada mensagem, com tópico, partição, offset e cabeçalhos creditpulse.*. */
    public static final class DesserializadorBruto implements KafkaRecordDeserializationSchema<Bruto> {
        private static final long serialVersionUID = 1L;

        @Override
        public void deserialize(ConsumerRecord<byte[], byte[]> r, Collector<Bruto> saida) {
            Bruto b = new Bruto(r.topic(), r.partition(), r.offset(), r.key(), r.value());
            b.timestamp = r.timestamp();
            for (Header h : r.headers()) {
                if (h.key().startsWith("creditpulse.") && h.value() != null) {
                    b.cabecalhos.put(h.key(), new String(h.value(), StandardCharsets.UTF_8));
                }
            }
            saida.collect(b);
        }

        @Override
        public TypeInformation<Bruto> getProducedType() {
            return TypeInformation.of(Bruto.class);
        }
    }
}
