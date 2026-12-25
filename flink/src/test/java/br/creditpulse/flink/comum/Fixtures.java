package br.creditpulse.flink.comum;

import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.MockSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.util.Map;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;

/** Mensagens de captura geradas dos .avsc de contracts/cdc/ e um registro de schemas em memória. */
public final class Fixtures {

    /** Um registro por JVM de teste: o operador o pega pelo {@link SerdesAvro.ClienteRegistro}. */
    public static final SchemaRegistryClient REGISTRO = new MockSchemaRegistryClient();
    public static final SerdesAvro.ClienteRegistro CLIENTE = () -> REGISTRO;

    private Fixtures() {}

    public static Schema cdc(String tabela, String parte) {
        return SerdesAvro.contrato("cdc", "cdc.core." + tabela + "-" + parte);
    }

    public static int registrar(String subject, Schema schema) {
        try {
            return REGISTRO.register(subject, new AvroSchema(schema));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    public static byte[] bytes(int id, Schema schema, Object valor) {
        try {
            ByteArrayOutputStream saida = new ByteArrayOutputStream();
            saida.write(0);
            saida.write(ByteBuffer.allocate(4).putInt(id).array());
            GenericData dados = SerdesAvro.dados();
            BinaryEncoder enc = EncoderFactory.get().binaryEncoder(saida, null);
            new GenericDatumWriter<>(schema, dados).write(valor, enc);
            enc.flush();
            return saida.toByteArray();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Linha do before/after com os valores dados (decimal em BigDecimal, data em LocalDate). */
    public static GenericRecord linha(String tabela, Map<String, Object> valores) {
        Schema envelope = cdc(tabela, "value");
        Schema linha = envelope.getField("after").schema().getTypes().get(1);
        GenericData.Record r = new GenericData.Record(linha);
        for (Schema.Field f : linha.getFields()) {
            Object v = valores.get(f.name());
            if (v instanceof LocalDate d) {
                v = (int) d.toEpochDay();
            }
            if (v == null && f.hasDefaultValue()) {
                v = GenericData.get().getDefaultValue(f);
            }
            r.put(f.name(), v);
        }
        return r;
    }

    public static GenericRecord envelope(String tabela, String op, GenericRecord antes,
            GenericRecord depois, long tsMs, long lsn) {
        Schema schema = cdc(tabela, "value");
        GenericData.Record fonte = new GenericData.Record(schema.getField("source").schema());
        fonte.put("version", "2.7");
        fonte.put("connector", "postgresql");
        fonte.put("name", "cdc");
        fonte.put("ts_ms", tsMs);
        fonte.put("snapshot", "r".equals(op) ? "true" : "false");
        fonte.put("db", "oltp");
        fonte.put("schema", "core");
        fonte.put("table", tabela);
        fonte.put("txId", 7L);
        fonte.put("lsn", lsn);
        GenericData.Record e = new GenericData.Record(schema);
        e.put("before", antes);
        e.put("after", depois);
        e.put("source", fonte);
        e.put("op", op);
        e.put("ts_ms", tsMs + 5);
        return e;
    }

    /** Bytes de chave e valor de uma mensagem de captura completa. */
    public static Bruto mensagem(String tabela, String op, GenericRecord antes, GenericRecord depois,
            long tsMs, long lsn, long offset) {
        Schema valor = cdc(tabela, "value");
        Schema chave = cdc(tabela, "key");
        int idValor = registrar("cdc.core." + tabela + "-value", valor);
        int idChave = registrar("cdc.core." + tabela + "-key", chave);
        GenericRecord linha = depois != null ? depois : antes;
        GenericData.Record k = new GenericData.Record(chave);
        for (Schema.Field f : chave.getFields()) {
            k.put(f.name(), linha.get(f.name()));
        }
        return new Bruto("cdc.core." + tabela, 0, offset, bytes(idChave, chave, k),
                bytes(idValor, valor, envelope(tabela, op, antes, depois, tsMs, lsn)));
    }

    public static GenericRecord contrato(long id, BigDecimal saldo) {
        return linha("contrato", Map.ofEntries(
                Map.entry("contrato_id", id), Map.entry("proposta_id", 10L), Map.entry("cliente_id", 42L),
                Map.entry("produto_id", 3), Map.entry("valor_principal", new BigDecimal("1000.00")),
                Map.entry("taxa_juros_mensal", new BigDecimal("0.0199")), Map.entry("prazo_meses", 12),
                Map.entry("data_contratacao", LocalDate.of(2026, 3, 1)),
                Map.entry("saldo_devedor", saldo), Map.entry("status", "ativo"),
                Map.entry("atualizado_em", "2026-03-01T12:00:00.123456Z")));
    }
}
