package br.creditpulse.flink.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import br.creditpulse.flink.comum.Ids;
import br.creditpulse.flink.comum.MascaraCpf;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.api.Schema;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;

/** Velocity por CPF e por dispositivo, um alerta por episódio, só ao vivo. */
class VelocitySqlTest {

    private static final String CPF = "12345678909";
    private final List<Row> propostas = new ArrayList<>();
    private long proximoId = 1;
    /** Pausa real entre propostas: sem ela, tudo chega num lote só e o watermark não passa à frente. */
    private long pausaMs = 0;

    private void proposta(long cliente, String dispositivo, String criado, String op) {
        propostas.add(Row.of(proximoId++, cliente, dispositivo, op, LocalDateTime.parse(criado)));
    }

    /** {@code n} propostas do cliente, uma por minuto a partir de {@code inicio}, dispositivos distintos. */
    private void rajadaCpf(long cliente, int n, String inicio) {
        LocalDateTime t = LocalDateTime.parse(inicio);
        for (int i = 0; i < n; i++) {
            proposta(cliente, "d-" + cliente + "-" + proximoId, t.plusMinutes(i).toString(), "c");
        }
    }

    /** Watermark a cada evento: o periódico não chega a andar numa fonte em memória. */
    private record PorEvento(long atrasoMs) implements WatermarkGenerator<Row> {
        @Override
        public void onEvent(Row r, long instante, WatermarkOutput saida) {
            saida.emitWatermark(new Watermark(instante - atrasoMs - 1));
        }

        @Override
        public void onPeriodicEmit(WatermarkOutput saida) {}
    }

    private List<Row> alertas(Map<String, String> trocas) throws Exception {
        SqlTeste s = new SqlTeste();
        if (propostas.isEmpty()) {
            proposta(-1, "x", "2000-01-01T00:00", "r");
        }
        long atrasoMs = 60_000L * Long.parseLong(
                SqlTeste.variaveis(trocas).get("watermark.proposta_atraso_min"));
        TypeInformation<Row> tipo = Types.ROW_NAMED(
                new String[] {"proposta_id", "cliente_id", "dispositivo_id", "op", "criado_bruto"},
                Types.LONG, Types.LONG, Types.STRING, Types.STRING, Types.LOCAL_DATE_TIME);
        long pausa = pausaMs;
        s.env.setBufferTimeout(1);
        DataStream<Row> fonte = s.env.fromData(tipo, propostas.toArray(new Row[0]))
                .map(r -> {
                    Thread.sleep(pausa);
                    return r;
                }).returns(tipo)
                .assignTimestampsAndWatermarks(WatermarkStrategy
                        .<Row>forGenerator(c -> new PorEvento(atrasoMs))
                        .withTimestampAssigner((r, t) -> ((LocalDateTime) r.getField("criado_bruto"))
                                .toInstant(ZoneOffset.UTC).toEpochMilli()));
        s.t.createTemporaryView("proposta", fonte,
                Schema.newBuilder().columnByExpression("criado_em", "CAST(criado_bruto AS TIMESTAMP(3))")
                        .watermark("criado_em", "SOURCE_WATERMARK()").build());
        s.t.createTemporaryView("cliente_bruto", s.env.fromData(Types.ROW_NAMED(
                new String[] {"cliente_id", "cpf", "op"}, Types.LONG, Types.STRING, Types.STRING),
                Row.of(42L, CPF, "r"), Row.of(43L, "98765432100", "r"), Row.of(44L, "11122233344", "r"),
                Row.of(45L, "55566677788", "r"), Row.of(46L, "99988877766", "r")),
                Schema.newBuilder().columnByExpression("pt", "PROCTIME()").build());
        s.t.executeSql("CREATE TEMPORARY VIEW cliente AS SELECT cliente_id, cpf, op, pt FROM cliente_bruto");
        s.visoes("velocity", trocas);
        assertTrue(s.mudancas("alertas_invalidos").isEmpty());
        return s.mudancas("alertas_validos");
    }

    private List<Row> alertas() throws Exception {
        return alertas(Map.of());
    }

    private static String inicio(Row r) {
        return ((LocalDateTime) r.getField("janela_inicio")).toString() + ":00";
    }

    @Test
    void cincoPropostasEmDezMinutosGeramUmAlertaEQuatroNao() throws Exception {
        rajadaCpf(42, 5, "2026-03-15T10:00");
        rajadaCpf(43, 4, "2026-03-15T10:00");
        List<Row> a = alertas();
        assertEquals(1, a.size());
        Row r = a.get(0);
        assertEquals("cpf", r.getField("entidade_tipo"));
        assertEquals(MascaraCpf.mascarar(CPF), r.getField("entidade_id"));
        assertEquals("ATENCAO", r.getField("severidade"));
        // Primeira janela que disparou: [09:55, 10:05).
        assertEquals(LocalDateTime.parse("2026-03-15T09:55"), r.getField("janela_inicio"));
        assertEquals(Ids.alertaId("VELOCITY_CHECK", "cpf:42", "2026-03-15T09:55:00"), r.getField("alerta_id"));
        assertEquals("5", ((Map<?, ?>) r.getField("metricas")).get("qtd_propostas"));
        assertEquals("velocity-v1", r.getField("versao_regra"));
    }

    @Test
    void mesmaRegraPorDispositivo() throws Exception {
        for (long c = 42; c <= 46; c++) {
            proposta(c, "aparelho-1", "2026-03-15T10:0" + (c - 42), "c");
        }
        List<Row> a = alertas();
        assertEquals(1, a.size());
        assertEquals("dispositivo", a.get(0).getField("entidade_tipo"));
        assertEquals("aparelho-1", a.get(0).getField("entidade_id"));
        assertEquals(Ids.alertaId("VELOCITY_CHECK", "dispositivo:aparelho-1", inicio(a.get(0))),
                a.get(0).getField("alerta_id"));
    }

    @Test
    void rajadaVistaPorVariasJanelasEnaFronteiraGeraUmUnicoAlerta() throws Exception {
        // 9 propostas entre 10:08 e 10:12: dezenas de janelas sobrepostas disparam.
        LocalDateTime t = LocalDateTime.parse("2026-03-15T10:08");
        for (int i = 0; i < 9; i++) {
            proposta(42, "d" + i, t.plusSeconds(30L * i).toString(), "c");
        }
        assertEquals(1, alertas().size());
    }

    @Test
    void doisEpisodiosSeparadosGeramDoisAlertas() throws Exception {
        rajadaCpf(42, 5, "2026-03-15T10:00");
        rajadaCpf(42, 5, "2026-03-15T14:00");
        assertEquals(2, alertas().size());
    }

    @Test
    void propostasEspacadasNaoAlertam() throws Exception {
        LocalDateTime t = LocalDateTime.parse("2026-03-15T10:00");
        for (int i = 0; i < 8; i++) {
            proposta(42, "d" + i, t.plusMinutes(15L * i).toString(), "c");
        }
        assertTrue(alertas().isEmpty());
    }

    @Test
    void severidadeCriticaComOitoOuMais() throws Exception {
        rajadaCpf(42, 8, "2026-03-15T10:00");
        rajadaCpf(43, 7, "2026-03-15T10:00");
        List<Row> a = alertas();
        assertEquals(2, a.size());
        for (Row r : a) {
            String esperado = MascaraCpf.mascarar(CPF).equals(r.getField("entidade_id")) ? "CRITICO" : "ATENCAO";
            assertEquals(esperado, r.getField("severidade"));
        }
    }

    @Test
    void retratoNaoAlerta() throws Exception {
        LocalDateTime t = LocalDateTime.parse("2026-03-15T10:00");
        for (int i = 0; i < 6; i++) {
            proposta(42, "d" + i, t.plusMinutes(i).toString(), "r");
        }
        assertTrue(alertas().isEmpty());
    }

    /** Depois de uma falha, a captura e o validador podem entregar a mesma proposta de novo. */
    @Test
    void propostaRepetidaContaUmaVez() throws Exception {
        rajadaCpf(42, 4, "2026-03-15T10:00");
        propostas.addAll(new ArrayList<>(propostas));
        assertTrue(alertas().isEmpty(), "quatro propostas não chegam ao limite");
        propostas.clear();
        rajadaCpf(42, 7, "2026-03-15T10:00");
        propostas.addAll(new ArrayList<>(propostas));
        List<Row> a = alertas();
        assertEquals(1, a.size());
        assertEquals("ATENCAO", a.get(0).getField("severidade"));
        assertEquals("7", ((Map<?, ?>) a.get(0).getField("metricas")).get("qtd_propostas"));
    }

    /** ADR 012, decisão 15: uma proposta de 40 min depois passa à frente do resto da rajada. */
    @Test
    void rajadaForaDeOrdemDentroDaToleranciaAindaAlerta() throws Exception {
        pausaMs = 200;
        rajadaCpf(42, 2, "2026-03-15T10:00");
        proposta(43, "outro", "2026-03-15T10:40", "c");
        rajadaCpf(42, 3, "2026-03-15T10:02");
        assertTrue(alertas(Map.of("watermark.proposta_atraso_min", "1")).isEmpty(),
                "com 1 min de tolerância a rajada se perde");
        assertEquals(1, alertas().size());
    }

    @Test
    void janelaELimiteVemDasVariaveis() throws Exception {
        rajadaCpf(42, 3, "2026-03-15T10:00");
        assertTrue(alertas().isEmpty());
        List<Row> a = alertas(Map.of("velocity.limite", "3"));
        assertEquals(1, a.size());
        assertEquals("3", ((Map<?, ?>) a.get(0).getField("metricas")).get("limite"));
    }
}
