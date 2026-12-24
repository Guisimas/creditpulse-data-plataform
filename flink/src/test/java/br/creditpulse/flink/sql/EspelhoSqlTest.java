package br.creditpulse.flink.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;

import br.creditpulse.flink.comum.ConversorDominio;
import br.creditpulse.flink.comum.SerdesAvro;
import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.formats.avro.AvroToRowDataConverters;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;

/** O espelho lê os eventos de domínio (com enums) e grava os rótulos da faixa e o JSONB. */
class EspelhoSqlTest {

    private static Object lerComoFlink(Schema contrato, Map<String, Object> campos, RowType tipo)
            throws Exception {
        GenericRecord r = ConversorDominio.registro(contrato, campos);
        ByteArrayOutputStream saida = new ByteArrayOutputStream();
        BinaryEncoder enc = EncoderFactory.get().binaryEncoder(saida, null);
        new GenericDatumWriter<>(contrato, SerdesAvro.dados()).write(r, enc);
        enc.flush();
        // Como o formato avro-confluent com 'avro-confluent.schema': o contrato é o schema de leitura.
        Object lido = new GenericDatumReader<>(contrato).read(null,
                DecoderFactory.get().binaryDecoder(saida.toByteArray(), null));
        return AvroToRowDataConverters.createRowConverter(tipo).convert(lido);
    }

    @Test
    void formatoLeOsEnumsEMapaDoAlertaComOSchemaDoContrato() throws Exception {
        Map<String, Object> campos = new LinkedHashMap<>();
        campos.put("alerta_id", "78c4b0da-a773-5277-b93e-a8193882c00d");
        campos.put("tipo", "FAIXA_ATRASO");
        campos.put("severidade", "CRITICO");
        campos.put("entidade_tipo", "contrato");
        campos.put("entidade_id", "123");
        campos.put("descricao", "x");
        campos.put("metricas", Map.of("dias_atraso", "91"));
        campos.put("versao_regra", "faixa-v1");
        campos.put("janela_inicio", null);
        campos.put("janela_fim", null);
        campos.put("detectado_em", 1_000L);
        RowType tipo = (RowType) DataTypes.ROW(
                DataTypes.FIELD("alerta_id", DataTypes.STRING()), DataTypes.FIELD("tipo", DataTypes.STRING()),
                DataTypes.FIELD("severidade", DataTypes.STRING()),
                DataTypes.FIELD("entidade_tipo", DataTypes.STRING()),
                DataTypes.FIELD("entidade_id", DataTypes.STRING()),
                DataTypes.FIELD("descricao", DataTypes.STRING()),
                DataTypes.FIELD("metricas", DataTypes.MAP(DataTypes.STRING(), DataTypes.STRING())),
                DataTypes.FIELD("versao_regra", DataTypes.STRING()),
                DataTypes.FIELD("janela_inicio", DataTypes.TIMESTAMP(3)),
                DataTypes.FIELD("janela_fim", DataTypes.TIMESTAMP(3)),
                DataTypes.FIELD("detectado_em", DataTypes.TIMESTAMP(3))).getLogicalType();
        RowData row = (RowData) lerComoFlink(SerdesAvro.contrato("dominio", "credito.alerta.v1-value"),
                campos, tipo);
        assertEquals("FAIXA_ATRASO", row.getString(1).toString());
        assertEquals("CRITICO", row.getString(2).toString());
        assertEquals("contrato", row.getString(3).toString());
        assertEquals(1, row.getMap(6).size());
        assertEquals(1_000L, row.getTimestamp(10, 3).getMillisecond());
    }

    @Test
    void formatoLeATransicaoComDecimalEData() throws Exception {
        Map<String, Object> campos = new LinkedHashMap<>();
        campos.put("evento_id", "c253c35c-28a2-5f41-bb49-b7a51280acae");
        campos.put("contrato_id", 123L);
        campos.put("cliente_id", 42L);
        campos.put("modalidade", "pessoal");
        campos.put("uf", "SP");
        campos.put("safra", "2026-01");
        campos.put("faixa_anterior", "atraso_1_30");
        campos.put("faixa_nova", "atraso_31_60");
        campos.put("dias_atraso", 31);
        campos.put("saldo_devedor", new BigDecimal("1234.56"));
        campos.put("data_referencia", (int) LocalDate.of(2026, 3, 15).toEpochDay());
        campos.put("processado_em", 5_000L);
        RowType tipo = (RowType) DataTypes.ROW(
                DataTypes.FIELD("evento_id", DataTypes.STRING()), DataTypes.FIELD("contrato_id", DataTypes.BIGINT()),
                DataTypes.FIELD("cliente_id", DataTypes.BIGINT()), DataTypes.FIELD("modalidade", DataTypes.STRING()),
                DataTypes.FIELD("uf", DataTypes.STRING()), DataTypes.FIELD("safra", DataTypes.STRING()),
                DataTypes.FIELD("faixa_anterior", DataTypes.STRING()),
                DataTypes.FIELD("faixa_nova", DataTypes.STRING()), DataTypes.FIELD("dias_atraso", DataTypes.INT()),
                DataTypes.FIELD("saldo_devedor", DataTypes.DECIMAL(12, 2)),
                DataTypes.FIELD("data_referencia", DataTypes.DATE()),
                DataTypes.FIELD("processado_em", DataTypes.TIMESTAMP(3))).getLogicalType();
        RowData row = (RowData) lerComoFlink(
                SerdesAvro.contrato("dominio", "credito.contrato.faixa_atraso.v1-value"), campos, tipo);
        assertEquals("pessoal", row.getString(3).toString());
        assertEquals("atraso_31_60", row.getString(7).toString());
        assertEquals(new BigDecimal("1234.56"), row.getDecimal(9, 12, 2).toBigDecimal());
        assertEquals((int) LocalDate.of(2026, 3, 15).toEpochDay(), row.getInt(10));
    }

    @Test
    void visoesConvertemRotulosEMetricas() throws Exception {
        SqlTeste s = new SqlTeste();
        s.t.createTemporaryView("faixa_atraso", s.env.fromData(Types.ROW_NAMED(new String[] {
            "evento_id", "contrato_id", "cliente_id", "modalidade", "uf", "safra", "faixa_anterior",
            "faixa_nova", "dias_atraso", "saldo_devedor", "data_referencia", "processado_em"},
                Types.STRING, Types.LONG, Types.LONG, Types.STRING, Types.STRING, Types.STRING, Types.STRING,
                Types.STRING, Types.INT, Types.BIG_DEC, Types.LOCAL_DATE, Types.LOCAL_DATE_TIME),
                Row.of("e1", 1L, 2L, "pessoal", "SP", "2026-01", "atraso_61_90", "mais_90", 91,
                        new BigDecimal("10.00"), LocalDate.of(2026, 5, 31), LocalDateTime.of(2026, 5, 31, 0, 0))));
        s.t.createTemporaryView("alerta", s.env.fromData(Types.ROW_NAMED(new String[] {
            "alerta_id", "tipo", "severidade", "entidade_tipo", "entidade_id", "descricao", "metricas",
            "versao_regra", "janela_inicio", "janela_fim", "detectado_em"},
                Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING,
                Types.MAP(Types.STRING, Types.STRING), Types.STRING, Types.LOCAL_DATE_TIME,
                Types.LOCAL_DATE_TIME, Types.LOCAL_DATE_TIME),
                Row.of("a1", "VELOCITY_CHECK", "ATENCAO", "cpf", "***.456.789-**", "d",
                        Map.of("qtd_propostas", "5", "limite", "5"), "velocity-v1", null, null,
                        LocalDateTime.of(2026, 5, 31, 0, 0))));
        s.visoes("espelho", Map.of());
        List<Row> t = s.mudancas("transicao_calc");
        assertEquals("61_90", t.get(0).getField("faixa_anterior"));
        assertEquals("mais_90", t.get(0).getField("faixa_nova"));
        List<Row> a = s.mudancas("alerta_calc");
        assertEquals("{\"limite\":\"5\",\"qtd_propostas\":\"5\"}", a.get(0).getField("metricas"));
    }
}
