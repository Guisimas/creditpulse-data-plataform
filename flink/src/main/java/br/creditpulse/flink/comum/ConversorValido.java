package br.creditpulse.flink.comum;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.HashMap;
import java.util.Map;
import org.apache.avro.LogicalType;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;

/**
 * Conversões entre o envelope do Debezium, o {@link Evento} e o registro validado:
 * decimal → decimal de mesma escala; {@code io.debezium.time.Date} → date;
 * {@code ZonedTimestamp} → timestamp-millis (UTC); UUID → uuid.
 */
public final class ConversorValido {

    public static final String OP = "op";
    public static final String LSN = "lsn";
    public static final String TX_ID = "tx_id";
    public static final String COMMIT_EM = "commit_em";
    public static final String DIA = "dia_simulado";
    public static final String ORIGEM_TOPICO = "origem_topico";
    public static final String ORIGEM_PARTICAO = "origem_particao";
    public static final String ORIGEM_OFFSET = "origem_offset";
    public static final String CONTRATO_VERSAO = "contrato_versao";

    private ConversorValido() {}

    // ------------------------------------------------------------ captura (Debezium) → Evento

    /** Colunas de uma linha do {@code before}/{@code after} do Debezium, em texto. */
    public static HashMap<String, String> colunasDeCaptura(GenericRecord linha) {
        HashMap<String, String> colunas = new HashMap<>();
        for (Schema.Field campo : linha.getSchema().getFields()) {
            colunas.put(campo.name(), textoDeCaptura(campo.schema(), linha.get(campo.name())));
        }
        return colunas;
    }

    static String textoDeCaptura(Schema schema, Object valor) {
        if (valor == null) {
            return null;
        }
        Schema s = semNulo(schema, valor);
        String nome = s.getProp("connect.name");
        if ("io.debezium.time.Date".equals(nome)) {
            return LocalDate.ofEpochDay(((Number) valor).longValue()).toString();
        }
        if ("io.debezium.time.ZonedTimestamp".equals(nome)) {
            return String.valueOf(instante(valor.toString()).toEpochMilli());
        }
        if (s.getLogicalType() instanceof LogicalTypes.Decimal dec) {
            BigDecimal bd = valor instanceof BigDecimal b ? b
                    : new BigDecimal(new java.math.BigInteger(bytes(valor)), dec.getScale());
            return bd.toPlainString();
        }
        return valor.toString();
    }

    static Instant instante(String texto) {
        try {
            return Instant.parse(texto);
        } catch (RuntimeException e) {
            return OffsetDateTime.parse(texto).toInstant();
        }
    }

    private static byte[] bytes(Object valor) {
        ByteBuffer bb = ((ByteBuffer) valor).duplicate();
        byte[] b = new byte[bb.remaining()];
        bb.get(b);
        return b;
    }

    private static Schema semNulo(Schema schema, Object valor) {
        if (schema.getType() != Schema.Type.UNION) {
            return schema;
        }
        for (Schema tipo : schema.getTypes()) {
            if (tipo.getType() != Schema.Type.NULL) {
                return tipo;
            }
        }
        return schema;
    }

    // ------------------------------------------------------------ Evento → registro validado

    public static GenericRecord paraValido(Evento e, Schema schema) {
        GenericData.Record r = new GenericData.Record(schema);
        for (Schema.Field campo : schema.getFields()) {
            String nome = campo.name();
            Object valor = switch (nome) {
                case OP -> e.op;
                case LSN -> e.lsn;
                case TX_ID -> e.txId;
                case COMMIT_EM -> e.commitEm;
                case DIA -> e.diaSimulado;
                case ORIGEM_TOPICO -> e.origemTopico;
                case ORIGEM_PARTICAO -> e.origemParticao;
                case ORIGEM_OFFSET -> e.origemOffset;
                case CONTRATO_VERSAO -> e.contratoVersao;
                default -> deTexto(campo.schema(), e.colunas.get(nome));
            };
            r.put(nome, valor);
        }
        return r;
    }

    /** A chave validada: o registro com a(s) coluna(s) da chave primária. */
    public static GenericRecord chaveValida(Evento e, Schema schemaChave) {
        GenericData.Record r = new GenericData.Record(schemaChave);
        for (Schema.Field campo : schemaChave.getFields()) {
            r.put(campo.name(), deTexto(campo.schema(), e.colunas.get(campo.name())));
        }
        return r;
    }

    /** Texto do {@link Evento} → valor Avro do tipo validado. */
    public static Object deTexto(Schema schema, String texto) {
        if (texto == null) {
            return null;
        }
        Schema s = semNulo(schema, texto);
        LogicalType logico = s.getLogicalType();
        if (logico instanceof LogicalTypes.Decimal dec) {
            return new BigDecimal(texto).setScale(dec.getScale(), RoundingMode.UNNECESSARY);
        }
        if (logico instanceof LogicalTypes.Date) {
            return (int) LocalDate.parse(texto).toEpochDay();
        }
        if (logico instanceof LogicalTypes.TimestampMillis) {
            return Long.parseLong(texto);
        }
        return switch (s.getType()) {
            case INT -> Integer.parseInt(texto);
            case LONG -> Long.parseLong(texto);
            case BOOLEAN -> Boolean.parseBoolean(texto);
            default -> texto;
        };
    }

    // ------------------------------------------------------------ registro validado → Evento

    public static Evento deValido(GenericRecord r) {
        Evento e = new Evento();
        e.op = r.get(OP).toString();
        e.lsn = (Long) r.get(LSN);
        e.txId = (Long) r.get(TX_ID);
        e.commitEm = (Long) r.get(COMMIT_EM);
        e.diaSimulado = (Integer) r.get(DIA);
        e.origemTopico = r.get(ORIGEM_TOPICO).toString();
        e.origemParticao = (Integer) r.get(ORIGEM_PARTICAO);
        e.origemOffset = (Long) r.get(ORIGEM_OFFSET);
        e.contratoVersao = (Integer) r.get(CONTRATO_VERSAO);
        e.tabela = Tabelas.deTopico(e.origemTopico);
        for (Schema.Field campo : r.getSchema().getFields()) {
            if (METADADOS.containsKey(campo.name())) {
                continue;
            }
            e.colunas.put(campo.name(), textoDeValido(campo.schema(), r.get(campo.name())));
        }
        return e;
    }

    private static final Map<String, Boolean> METADADOS = Map.of(OP, true, LSN, true, TX_ID, true,
            COMMIT_EM, true, DIA, true, ORIGEM_TOPICO, true, ORIGEM_PARTICAO, true, ORIGEM_OFFSET,
            true, CONTRATO_VERSAO, true);

    static String textoDeValido(Schema schema, Object valor) {
        if (valor == null) {
            return null;
        }
        Schema s = semNulo(schema, valor);
        LogicalType logico = s.getLogicalType();
        if (logico instanceof LogicalTypes.Decimal dec) {
            BigDecimal bd = valor instanceof BigDecimal b ? b
                    : new BigDecimal(new java.math.BigInteger(bytes(valor)), dec.getScale());
            return bd.toPlainString();
        }
        if (logico instanceof LogicalTypes.Date) {
            return LocalDate.ofEpochDay(((Number) valor).longValue()).toString();
        }
        return valor.toString();
    }
}
