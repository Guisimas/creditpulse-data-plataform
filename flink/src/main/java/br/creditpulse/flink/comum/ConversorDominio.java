package br.creditpulse.flink.comum;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.avro.LogicalType;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;

/**
 * Monta os eventos de domínio ({@code credito.*}) a partir de um mapa de campos, com os símbolos dos
 * enums, e os serializa em JSON para a {@code dlq.dominio} quando o contrato recusa.
 */
public final class ConversorDominio {

    private ConversorDominio() {}

    /** Mapa {@code campo → valor} → registro do contrato; lança se algum campo não couber. */
    public static GenericRecord registro(Schema schema, Map<String, Object> valores) {
        GenericData.Record r = new GenericData.Record(schema);
        for (Schema.Field campo : schema.getFields()) {
            Object valor = valores.get(campo.name());
            r.put(campo.name(), converter(campo.name(), campo.schema(), valor));
        }
        if (!GenericData.get().validate(schema, comoValidavel(schema, r))) {
            throw new IllegalArgumentException("evento não passa no contrato " + schema.getFullName());
        }
        return r;
    }

    private static Object converter(String nome, Schema schema, Object valor) {
        if (valor == null) {
            if (schema.getType() == Schema.Type.UNION && schema.getTypes().get(0).getType() == Schema.Type.NULL) {
                return null;
            }
            throw new IllegalArgumentException("campo obrigatório nulo: " + nome);
        }
        Schema s = schema;
        if (s.getType() == Schema.Type.UNION) {
            s = s.getTypes().stream().filter(t -> t.getType() != Schema.Type.NULL).findFirst().orElseThrow();
        }
        LogicalType logico = s.getLogicalType();
        if (logico instanceof LogicalTypes.Decimal dec) {
            return new BigDecimal(valor.toString()).setScale(dec.getScale(), RoundingMode.UNNECESSARY);
        }
        if (logico instanceof LogicalTypes.Date) {
            return valor instanceof LocalDate d ? (int) d.toEpochDay() : ((Number) valor).intValue();
        }
        if (logico instanceof LogicalTypes.TimestampMillis) {
            return millis(valor);
        }
        return switch (s.getType()) {
            case ENUM -> {
                String simbolo = valor.toString();
                if (!s.getEnumSymbols().contains(simbolo)) {
                    throw new IllegalArgumentException("valor fora do enum " + s.getName() + " em " + nome);
                }
                yield new GenericData.EnumSymbol(s, simbolo);
            }
            case LONG -> ((Number) valor).longValue();
            case INT -> ((Number) valor).intValue();
            case MAP -> {
                Map<String, String> m = new LinkedHashMap<>();
                ((Map<?, ?>) valor).forEach((k, v) -> m.put(String.valueOf(k), v == null ? null : v.toString()));
                yield m;
            }
            default -> valor.toString();
        };
    }

    static long millis(Object valor) {
        if (valor instanceof Instant i) {
            return i.toEpochMilli();
        }
        if (valor instanceof LocalDateTime ldt) {
            return ldt.toInstant(ZoneOffset.UTC).toEpochMilli();
        }
        if (valor instanceof java.sql.Timestamp ts) {
            return ts.getTime();
        }
        return ((Number) valor).longValue();
    }

    /** O validate do Avro não conhece BigDecimal: troca decimais por bytes só para a checagem. */
    private static GenericRecord comoValidavel(Schema schema, GenericRecord r) {
        GenericData.Record copia = new GenericData.Record(schema);
        for (Schema.Field campo : schema.getFields()) {
            Object v = r.get(campo.name());
            copia.put(campo.name(), v instanceof BigDecimal b
                    ? java.nio.ByteBuffer.wrap(b.unscaledValue().toByteArray()) : v);
        }
        return copia;
    }

    /** JSON simples (texto, número, booleano, mapa) para a {@code dlq.dominio}. */
    public static byte[] json(Map<String, ?> valores) {
        StringBuilder sb = new StringBuilder();
        escrever(sb, valores);
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }

    private static void escrever(StringBuilder sb, Object v) {
        if (v == null) {
            sb.append("null");
        } else if (v instanceof Map<?, ?> m) {
            sb.append('{');
            boolean primeiro = true;
            for (Map.Entry<?, ?> e : m.entrySet()) {
                if (!primeiro) {
                    sb.append(',');
                }
                primeiro = false;
                texto(sb, String.valueOf(e.getKey()));
                sb.append(':');
                escrever(sb, e.getValue());
            }
            sb.append('}');
        } else if (v instanceof Number || v instanceof Boolean) {
            sb.append(v instanceof BigDecimal b ? b.toPlainString() : v.toString());
        } else {
            texto(sb, v.toString());
        }
    }

    private static void texto(StringBuilder sb, String s) {
        sb.append('"');
        for (char c : s.toCharArray()) {
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        sb.append('"');
    }
}
