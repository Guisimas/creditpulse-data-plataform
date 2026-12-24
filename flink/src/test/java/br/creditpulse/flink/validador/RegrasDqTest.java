package br.creditpulse.flink.validador;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import br.creditpulse.flink.comum.Bruto;
import br.creditpulse.flink.comum.Evento;
import br.creditpulse.flink.comum.Fixtures;
import br.creditpulse.flink.comum.MensagemKafka;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.api.operators.ProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** DQ-02 a DQ-06, ordem das regras, cabeçalhos e evolução de contrato. */
class RegrasDqTest {

    private static final Clock RELOGIO = Clock.fixed(Instant.parse("2026-03-02T10:00:00Z"), ZoneOffset.UTC);
    private static final long MIN = 60_000L;
    private static long offset = 100;

    private static Evento evento(String tabela, String op, String... pares) {
        Evento e = new Evento();
        e.tabela = tabela;
        e.op = op;
        e.colunas.putAll(Evento.mapa(pares));
        e.origemTopico = "cdc.core." + tabela;
        e.origemParticao = 2;
        e.origemOffset = offset++;
        e.contratoVersao = 17;
        e.chaveBruta = ("k" + e.origemOffset).getBytes(StandardCharsets.UTF_8);
        e.valorBruto = ("v" + e.origemOffset).getBytes(StandardCharsets.UTF_8);
        return e;
    }

    private static Evento cliente(long id) {
        return evento("cliente", "c", "cliente_id", String.valueOf(id), "renda_mensal", "3000.00", "uf", "SP");
    }

    private static Evento contrato(long id, long cliente, String data) {
        return evento("contrato", "c", "contrato_id", String.valueOf(id), "cliente_id", String.valueOf(cliente),
                "valor_principal", "1000.00", "saldo_devedor", "1000.00", "status", "ativo",
                "data_contratacao", data);
    }

    private static Evento parcela(long id, long contrato, String vencimento) {
        return evento("parcela", "c", "parcela_id", String.valueOf(id), "contrato_id", String.valueOf(contrato),
                "valor_parcela", "100.00", "valor_pago", "0.00", "status", "aberta",
                "data_vencimento", vencimento);
    }

    private static Evento pagamento(long id, long parcela, String valor) {
        return evento("pagamento", "c", "pagamento_id", String.valueOf(id), "parcela_id", String.valueOf(parcela),
                "valor", valor, "meio", "pix");
    }

    // ------------------------------------------------------------------ DQ-02 e DQ-03

    private static String regra(Evento e) {
        String[] f = RegrasDq.avaliar(e);
        return f == null ? null : f[0];
    }

    @ParameterizedTest
    @CsvSource({
        "cliente,renda_mensal", "proposta,valor_solicitado", "contrato,valor_principal",
        "contrato,saldo_devedor", "parcela,valor_parcela", "parcela,valor_pago", "pagamento,valor"})
    void dq02DinheiroNuloOuNegativo(String tabela, String coluna) {
        Evento base = switch (tabela) {
            case "cliente" -> cliente(1);
            case "proposta" -> evento("proposta", "c", "cliente_id", "1", "valor_solicitado", "500.00",
                    "canal", "app", "status", "em_analise");
            case "contrato" -> contrato(1, 1, "2026-01-01");
            case "parcela" -> parcela(1, 1, "2026-02-01");
            default -> pagamento(1, 1, "10.00");
        };
        assertEquals(null, regra(base));
        Evento nulo = base.copia();
        nulo.colunas.remove(coluna);
        assertEquals("DQ-02", regra(nulo));
        Evento negativo = base.copia();
        negativo.colunas.put(coluna, "-0.01");
        assertEquals("DQ-02", regra(negativo));
        Evento zero = base.copia();
        zero.colunas.put(coluna, "0.00");
        assertEquals(null, regra(zero), "zero não é negativo");
    }

    @ParameterizedTest
    @CsvSource({
        "proposta,status", "proposta,canal", "contrato,status", "parcela,status", "pagamento,meio",
        "cliente,uf"})
    void dq03ForaDoDominio(String tabela, String coluna) {
        Evento base = switch (tabela) {
            case "cliente" -> cliente(1);
            case "proposta" -> evento("proposta", "c", "cliente_id", "1", "valor_solicitado", "500.00",
                    "canal", "app", "status", "em_analise");
            case "contrato" -> contrato(1, 1, "2026-01-01");
            case "parcela" -> parcela(1, 1, "2026-02-01");
            default -> pagamento(1, 1, "10.00");
        };
        Evento fora = base.copia();
        fora.colunas.put(coluna, "XX_invalido");
        assertEquals("DQ-03", regra(fora));
    }

    @Test
    void primeiraRegraReprovadaDefineOCodigo() {
        Evento e = contrato(1, 1, "2026-01-01");
        e.colunas.put("saldo_devedor", "-1.00");
        e.colunas.put("status", "invalido");
        assertEquals("DQ-02", regra(e));
    }

    @Test
    void remocaoNaoEhChecada() {
        Evento e = contrato(1, 1, "2026-01-01");
        e.op = "d";
        e.colunas.put("status", "invalido");
        assertEquals(null, regra(e));
    }

    @Test
    void reprovadoVaiParaADlqComBytesOriginaisECabecalhos() throws Exception {
        Evento e = pagamento(9, 1, "10.00");
        e.colunas.put("meio", "cheque");
        e.cabecalhos.put("creditpulse.injecao", "exec-1:DQ-03");
        try (OneInputStreamOperatorTestHarness<Evento, Evento> h = new OneInputStreamOperatorTestHarness<>(
                new ProcessOperator<>(new RegrasDq(RELOGIO)))) {
            h.open();
            h.processElement(new StreamRecord<>(e, 0L));
            assertTrue(h.extractOutputValues().isEmpty());
            MensagemKafka m = h.getSideOutput(RegrasDq.DLQ).poll().getValue();
            assertEquals("dlq.cdc", m.topico);
            assertArrayEquals(e.chaveBruta, m.chave);
            assertArrayEquals(e.valorBruto, m.valor);
            assertEquals("cdc.core.pagamento", m.cabecalhos.get("dlq.topico"));
            assertEquals("2", m.cabecalhos.get("dlq.particao"));
            assertEquals(String.valueOf(e.origemOffset), m.cabecalhos.get("dlq.offset"));
            assertEquals("DQ-03", m.cabecalhos.get("dlq.regra"));
            assertEquals("17", m.cabecalhos.get("dlq.contrato_versao"));
            assertEquals("2026-03-02T10:00:00Z", m.cabecalhos.get("dlq.horario"));
            assertEquals("exec-1:DQ-03", m.cabecalhos.get("creditpulse.injecao"));
        }
    }

    @Test
    void erroNuncaLevaCpf() {
        Evento e = cliente(1);
        e.colunas.put("uf", "12345678901");
        String[] f = RegrasDq.avaliar(e);
        assertEquals("DQ-03", f[0]);
        assertFalse(br.creditpulse.flink.comum.Dlq.higienizar(f[1]).contains("12345678901"));
    }

    // ------------------------------------------------------------------ DQ-04 a DQ-06

    private record Saida(List<Evento> aprovados, List<MensagemKafka> dlq) {}

    private static final class Harness implements AutoCloseable {
        final KeyedOneInputStreamOperatorTestHarness<String, Referencias.Pedido, Evento> h;

        Harness() throws Exception {
            h = new KeyedOneInputStreamOperatorTestHarness<>(
                    new KeyedProcessOperator<>(new Referencias(Duration.ofMinutes(5), RELOGIO)),
                    p -> p.chave, Types.STRING);
            h.open();
            h.processWatermark(0);
        }

        void enviar(Evento... eventos) throws Exception {
            for (Evento e : eventos) {
                for (Referencias.Pedido p : Referencias.pedidos(e)) {
                    h.processElement(new StreamRecord<>(p, 0L));
                }
            }
        }

        /** O watermark chega a {@code m} minutos depois do commit_em dos eventos (instante 0). */
        void minutos(long m) throws Exception {
            h.processWatermark(m * MIN);
        }

        Saida saida() {
            ConcurrentLinkedQueue<StreamRecord<MensagemKafka>> lado = h.getSideOutput(Referencias.DLQ);
            List<MensagemKafka> dlq = new ArrayList<>();
            if (lado != null) {
                lado.forEach(r -> dlq.add(r.getValue()));
            }
            return new Saida(h.extractOutputValues(), dlq);
        }

        @Override
        public void close() throws Exception {
            h.close();
        }
    }

    @Test
    void dq04VencimentoAntesDaContratacao() throws Exception {
        try (Harness t = new Harness()) {
            t.enviar(cliente(1), contrato(10, 1, "2026-03-01"), parcela(100, 10, "2026-02-28"),
                    parcela(101, 10, "2026-03-01"));
            Saida s = t.saida();
            assertEquals(List.of("cliente", "contrato", "parcela"),
                    s.aprovados().stream().map(e -> e.tabela).toList());
            assertEquals("101", s.aprovados().get(2).col("parcela_id"));
            assertEquals(1, s.dlq().size());
            assertEquals("DQ-04", s.dlq().get(0).cabecalhos.get("dlq.regra"));
        }
    }

    @Test
    void dq05PagamentoMaiorQueAParcela() throws Exception {
        try (Harness t = new Harness()) {
            t.enviar(cliente(1), contrato(10, 1, "2026-03-01"), parcela(100, 10, "2026-04-01"),
                    pagamento(1, 100, "100.00"), pagamento(2, 100, "100.01"));
            Saida s = t.saida();
            assertEquals(4, s.aprovados().size());
            assertEquals("DQ-05", s.dlq().get(0).cabecalhos.get("dlq.regra"));
        }
    }

    @Test
    void dq06OrfaoAprovadoQuandoAReferenciaChegaEm4Min() throws Exception {
        try (Harness t = new Harness()) {
            t.enviar(parcela(100, 10, "2026-04-01"));
            t.minutos(4);
            assertTrue(t.saida().aprovados().isEmpty());
            t.enviar(cliente(1), contrato(10, 1, "2026-03-01"));
            t.minutos(10);
            Saida s = t.saida();
            assertEquals(3, s.aprovados().size());
            assertTrue(s.dlq().isEmpty());
        }
    }

    @Test
    void dq06OrfaoVaiParaADlqDepoisDe5Min() throws Exception {
        try (Harness t = new Harness()) {
            Evento orfao = pagamento(1, -999, "10.00");
            orfao.cabecalhos.put("creditpulse.injecao", "exec-1:DQ-06");
            t.enviar(orfao);
            t.minutos(4);
            assertTrue(t.saida().dlq().isEmpty());
            t.minutos(5);
            Saida s = t.saida();
            assertTrue(s.aprovados().isEmpty());
            MensagemKafka m = s.dlq().get(0);
            assertEquals("DQ-06", m.cabecalhos.get("dlq.regra"));
            assertEquals("exec-1:DQ-06", m.cabecalhos.get("creditpulse.injecao"));
            assertArrayEquals(orfao.valorBruto, m.valor);
            // Uma referência que chega depois não ressuscita o evento.
            t.enviar(parcela(-999, 10, "2026-04-01"));
            t.enviar(cliente(1), contrato(10, 1, "2026-03-01"));
            assertEquals(1, t.saida().dlq().size());
            assertFalse(t.saida().aprovados().stream().anyMatch(e -> "pagamento".equals(e.tabela)));
        }
    }

    @Test
    void dq06NaoVenceEnquantoOBacklogAndaSoPeloWatermark() throws Exception {
        try (Harness t = new Harness()) {
            // O retrato atrasado: a parcela chega e o contrato vem 20 min de relógio depois, mas o
            // watermark ainda não passou do commit_em + 5 min. Nada vai para a DLQ.
            t.enviar(parcela(100, 10, "2026-04-01"));
            t.h.setProcessingTime(20 * MIN);
            t.minutos(3);
            t.enviar(cliente(1), contrato(10, 1, "2026-03-01"));
            t.minutos(10);
            assertTrue(t.saida().dlq().isEmpty());
            assertEquals(3, t.saida().aprovados().size());
        }
    }

    @Test
    void dq04DependeDaReferenciaEDq06VemAntes() throws Exception {
        try (Harness t = new Harness()) {
            // Parcela com vencimento antigo e contrato ausente: o código é DQ-06, não DQ-04.
            t.enviar(parcela(100, 77, "1990-01-01"));
            t.minutos(6);
            assertEquals("DQ-06", t.saida().dlq().get(0).cabecalhos.get("dlq.regra"));
        }
    }

    @Test
    void remocoesECalendarioPassamDireto() throws Exception {
        try (Harness t = new Harness()) {
            Evento remocao = parcela(100, 77, "2026-01-01");
            remocao.op = "d";
            Evento dia = evento("calendario_operacional", "c", "data_referencia", "2026-03-01");
            t.enviar(remocao, dia);
            assertEquals(2, t.saida().aprovados().size());
        }
    }

    // ------------------------------------------------------------------ evolução de contrato

    @Test
    void versaoNovaCompativelDoContratoDeOrigemPassa() throws Exception {
        Schema v1 = Fixtures.cdc("contrato", "value");
        Schema v2 = new Schema.Parser().parse(v1.toString().replaceFirst(
                "(\"name\"\\s*:\\s*\"Value\"[^\\[]*\"fields\"\\s*:\\s*\\[)",
                "$1{\"name\":\"campo_novo\",\"type\":[\"null\",\"string\"],\"default\":null},"));
        assertTrue(v2.toString().contains("campo_novo"), "o schema v2 deve ter o campo novo");
        GenericRecord e1 = Fixtures.envelope("contrato", "c", null,
                Fixtures.contrato(5L, new BigDecimal("10.00")), 1_000L, 1L);
        GenericRecord e2 = copiar(e1, v2);
        ((GenericRecord) e2.get("after")).put("campo_novo", "x");
        int id = Fixtures.registrar("cdc.core.contrato-value", v2);
        Bruto modelo = Fixtures.mensagem("contrato", "c", null,
                Fixtures.contrato(5L, new BigDecimal("10.00")), 1_000L, 1L, 1L);
        Bruto b = new Bruto(modelo.topico, 0, 2L, modelo.chave, Fixtures.bytes(id, v2, e2));
        try (OneInputStreamOperatorTestHarness<Bruto, Evento> h = new OneInputStreamOperatorTestHarness<>(
                new ProcessOperator<>(new Decodificacao(Fixtures.CLIENTE, RELOGIO)))) {
            h.open();
            h.processElement(new StreamRecord<>(b, 0L));
            assertEquals(1, h.extractOutputValues().size());
            assertEquals(null, h.getSideOutput(Decodificacao.DLQ));
            Evento e = h.extractOutputValues().get(0);
            assertEquals(id, e.contratoVersao);
            assertEquals(null, RegrasDq.avaliar(e));
        }
    }

    private static GenericRecord copiar(GenericRecord origem, Schema destino) {
        GenericData.Record r = new GenericData.Record(destino);
        for (Schema.Field f : destino.getFields()) {
            Object v = origem.getSchema().getField(f.name()) == null ? null : origem.get(f.name());
            if (v instanceof GenericRecord sub) {
                Schema alvo = f.schema().getType() == Schema.Type.UNION
                        ? f.schema().getTypes().stream().filter(s -> s.getType() == Schema.Type.RECORD)
                                .findFirst().orElseThrow()
                        : f.schema();
                v = copiar(sub, alvo);
            }
            r.put(f.name(), v);
        }
        return r;
    }
}
