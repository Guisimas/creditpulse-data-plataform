package br.creditpulse.flink.comum;

import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import org.apache.avro.Conversions;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;

/**
 * Formato do registro de schemas (byte mágico 0, id de 4 bytes, Avro binário): decodificação dos
 * bytes de captura com cache de schemas (DQ-01) e codificação dos registros validados e de domínio
 * com os contratos versionados no repositório.
 */
public final class SerdesAvro {

    public static final byte MAGICO = 0;

    private SerdesAvro() {}

    /** Cria o cliente do registro dentro do operador (o cliente não é serializável). */
    @FunctionalInterface
    public interface ClienteRegistro extends Serializable {
        SchemaRegistryClient criar();

        static ClienteRegistro url(String url) {
            return () -> new CachedSchemaRegistryClient(url, 1000);
        }
    }

    /** GenericData com decimal em BigDecimal (dinheiro nunca passa por ponto flutuante). */
    public static GenericData dados() {
        GenericData gd = new GenericData();
        gd.addLogicalTypeConversion(new Conversions.DecimalConversion());
        return gd;
    }

    /** Contrato versionado empacotado no jar: {@code contratos/<grupo>/<subject>.avsc}. */
    public static Schema contrato(String grupo, String subject) {
        String recurso = "/contratos/" + grupo + "/" + subject + ".avsc";
        try (InputStream in = SerdesAvro.class.getResourceAsStream(recurso)) {
            if (in == null) {
                throw new IllegalStateException("contrato ausente no jar: " + recurso);
            }
            return new Schema.Parser().parse(new String(in.readAllBytes(), StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Falha de decodificação (DQ-01), com o id do schema quando ele chegou a ser lido. */
    public static final class FalhaDecodificacao extends Exception {
        private static final long serialVersionUID = 1L;
        public final Integer schemaId;

        public FalhaDecodificacao(String mensagem, Integer schemaId) {
            super(mensagem);
            this.schemaId = schemaId;
        }
    }

    /** Resultado da decodificação: o id do schema de origem e o registro. */
    public record Decodificado(int schemaId, Schema schema, Object valor) {}

    /** Decodifica bytes no formato do registro, com cache de schemas por id. */
    public static final class Decodificador {
        private final SchemaRegistryClient cliente;
        private final Map<Integer, Schema> cache = new HashMap<>();
        private final GenericData dados = dados();

        public Decodificador(SchemaRegistryClient cliente) {
            this.cliente = cliente;
        }

        public Decodificado decodificar(byte[] bytes) throws FalhaDecodificacao {
            if (bytes == null || bytes.length < 5) {
                throw new FalhaDecodificacao("mensagem com menos de 5 bytes", null);
            }
            ByteBuffer buffer = ByteBuffer.wrap(bytes);
            if (buffer.get() != MAGICO) {
                throw new FalhaDecodificacao("byte mágico diferente de 0", null);
            }
            int id = buffer.getInt();
            Schema schema = schemaPorId(id);
            try {
                GenericDatumReader<Object> leitor = new GenericDatumReader<>(schema, schema, dados);
                BinaryDecoder decoder = DecoderFactory.get()
                        .binaryDecoder(bytes, 5, bytes.length - 5, null);
                Object valor = leitor.read(null, decoder);
                if (!decoder.isEnd()) {
                    throw new FalhaDecodificacao("bytes sobrando depois do registro", id);
                }
                return new Decodificado(id, schema, valor);
            } catch (IOException | RuntimeException e) {
                throw new FalhaDecodificacao("desserialização falhou com o schema " + id + ": "
                        + e.getClass().getSimpleName(), id);
            }
        }

        private Schema schemaPorId(int id) throws FalhaDecodificacao {
            Schema s = cache.get(id);
            if (s != null) {
                return s;
            }
            try {
                ParsedSchema parsed = cliente.getSchemaById(id);
                if (!(parsed instanceof AvroSchema avro)) {
                    throw new FalhaDecodificacao("schema " + id + " não é Avro", id);
                }
                s = avro.rawSchema();
                cache.put(id, s);
                return s;
            } catch (FalhaDecodificacao e) {
                throw e;
            } catch (Exception e) {
                throw new FalhaDecodificacao("schema " + id + " desconhecido no registro", null);
            }
        }
    }

    /** Codifica registros de um subject com o contrato do repositório (registrado na abertura). */
    public static final class Codificador {
        private final Schema schema;
        private final int id;
        private final GenericDatumWriter<Object> escritor;
        private BinaryEncoder encoder;

        public Codificador(SchemaRegistryClient cliente, String subject, Schema schema) {
            this.schema = schema;
            try {
                this.id = cliente.register(subject, new AvroSchema(schema));
            } catch (Exception e) {
                throw new IllegalStateException("não foi possível registrar " + subject + ": "
                        + e.getMessage(), e);
            }
            this.escritor = new GenericDatumWriter<>(schema, dados());
        }

        public Schema schema() {
            return schema;
        }

        public int id() {
            return id;
        }

        public byte[] codificar(Object valor) {
            try {
                ByteArrayOutputStream saida = new ByteArrayOutputStream();
                saida.write(MAGICO);
                saida.write(ByteBuffer.allocate(4).putInt(id).array());
                encoder = EncoderFactory.get().binaryEncoder(saida, encoder);
                escritor.write(valor, encoder);
                encoder.flush();
                return saida.toByteArray();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }
}
