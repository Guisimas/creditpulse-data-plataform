package br.creditpulse.flink.validador;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import br.creditpulse.flink.comum.Bruto;
import br.creditpulse.flink.comum.ConversorValido;
import br.creditpulse.flink.comum.Evento;
import br.creditpulse.flink.comum.Fixtures;
import br.creditpulse.flink.comum.MensagemKafka;
import br.creditpulse.flink.comum.SerdesAvro;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.stream.Collectors;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.streaming.api.operators.ProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class DecodificacaoTest {

    private static final Clock RELOGIO = Clock.fixed(Instant.parse("2026-03-02T10:00:00Z"), ZoneOffset.UTC);
    private static final long TS = Instant.parse("2026-03-01T15:00:00Z").toEpochMilli();

    private record Saida(List<Evento> eventos, List<MensagemKafka> dlq) {}

    private static Saida processar(Bruto... brutos) throws Exception {
        try (OneInputStreamOperatorTestHarness<Bruto, Evento> h = new OneInputStreamOperatorTestHarness<>(
                new ProcessOperator<>(new Decodificacao(Fixtures.CLIENTE, RELOGIO)))) {
            h.open();
            for (Bruto b : brutos) {
                h.processElement(new StreamRecord<>(b, 0L));
            }
            List<Evento> eventos = h.extractOutputValues();
            ConcurrentLinkedQueue<StreamRecord<MensagemKafka>> lado = h.getSideOutput(Decodificacao.DLQ);
            List<MensagemKafka> dlq = lado == null ? List.of()
                    : lado.stream().map(StreamRecord::getValue).collect(Collectors.toList());
            return new Saida(eventos, dlq);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"c", "u", "r"})
    void envelopeViraEventoComMetadados(String op) throws Exception {
        GenericRecord antes = "u".equals(op) ? Fixtures.contrato(123L, new BigDecimal("900.00")) : null;
        Bruto b = Fixtures.mensagem("contrato", op, antes, Fixtures.contrato(123L, new BigDecimal("850.10")),
                TS, 9_001L, 77L);
        Saida s = processar(b);
        assertEquals(0, s.dlq().size());
        Evento e = s.eventos().get(0);
        assertEquals("contrato", e.tabela);
        assertEquals(op, e.op);
        assertEquals(9_001L, e.lsn);
        assertEquals(7L, e.txId);
        assertEquals(TS, e.commitEm);
        assertEquals("cdc.core.contrato", e.origemTopico);
        assertEquals(77L, e.origemOffset);
        assertEquals("850.10", e.col("saldo_devedor"));
        assertEquals("0.0199", e.col("taxa_juros_mensal"));
        assertEquals("2026-03-01", e.col("data_contratacao"));
        assertEquals(String.valueOf(Instant.parse("2026-03-01T12:00:00.123Z").toEpochMilli()),
                e.col("atualizado_em"));
        assertEquals("3", e.col("produto_id"));
        assertArrayEquals(b.valor, e.valorBruto);
    }

    @Test
    void deleteUsaOBefore() throws Exception {
        Saida s = processar(Fixtures.mensagem("contrato", "d",
                Fixtures.contrato(5L, new BigDecimal("1.00")), null, TS, 1L, 1L));
        assertEquals("d", s.eventos().get(0).op);
        assertEquals("5", s.eventos().get(0).col("contrato_id"));
    }

    @Test
    void tombstoneEhIgnorado() throws Exception {
        Saida s = processar(new Bruto("cdc.core.contrato", 0, 3L, new byte[] {0, 0, 0, 0, 1}, null));
        assertTrue(s.eventos().isEmpty());
        assertTrue(s.dlq().isEmpty());
    }

    @Test
    void maiorNumeric12_2ECentavosSaoExatosNoRegistroValidado() throws Exception {
        BigDecimal maior = new BigDecimal("9999999999.99");
        Evento e = processar(Fixtures.mensagem("contrato", "c", null, Fixtures.contrato(1L, maior),
                TS, 1L, 1L)).eventos().get(0);
        e.diaSimulado = (int) LocalDate.of(2026, 3, 1).toEpochDay();
        e.contratoVersao = 3;
        Schema valido = SerdesAvro.contrato("valido", "valido.core.contrato-value");
        GenericRecord r = ConversorValido.paraValido(e, valido);
        assertEquals(maior, r.get("saldo_devedor"));
        assertEquals(new BigDecimal("1000.00"), r.get("valor_principal"));
        assertEquals((int) LocalDate.of(2026, 3, 1).toEpochDay(), r.get("data_contratacao"));
        assertEquals(TS, r.get("commit_em"));
        assertEquals("c", r.get("op").toString());

        // A ida e a volta pelos bytes do registro preservam tudo.
        int id = Fixtures.registrar("valido.core.contrato-value", valido);
        byte[] bytes = Fixtures.bytes(id, valido, r);
        GenericRecord lido = (GenericRecord) new SerdesAvro.Decodificador(Fixtures.REGISTRO)
                .decodificar(bytes).valor();
        Evento volta = ConversorValido.deValido(lido);
        assertEquals("9999999999.99", volta.col("saldo_devedor"));
        assertEquals("2026-03-01", volta.col("data_contratacao"));
        assertEquals("contrato", volta.tabela);
        assertEquals(e.diaSimulado, volta.diaSimulado);
    }

    @Test
    void cadaTabelaDoCoreTemContratoValidoCompativelComOEvento() throws Exception {
        for (String tabela : br.creditpulse.flink.comum.Tabelas.TODAS) {
            assertNotNull(SerdesAvro.contrato("valido", "valido.core." + tabela + "-value"));
            assertNotNull(SerdesAvro.contrato("valido", "valido.core." + tabela + "-key"));
        }
    }

    private static void assertDlq(MensagemKafka m, Bruto original) {
        assertEquals("dlq.cdc", m.topico);
        assertArrayEquals(original.chave, m.chave);
        assertArrayEquals(original.valor, m.valor);
        assertEquals("cdc.core.contrato", m.cabecalhos.get("dlq.topico"));
        assertEquals("0", m.cabecalhos.get("dlq.particao"));
        assertEquals(String.valueOf(original.offset), m.cabecalhos.get("dlq.offset"));
        assertEquals("DQ-01", m.cabecalhos.get("dlq.regra"));
        assertTrue(!m.cabecalhos.get("dlq.erro").isBlank());
        assertEquals("desconhecido", m.cabecalhos.get("dlq.contrato_versao"));
        assertEquals("2026-03-02T10:00:00Z", m.cabecalhos.get("dlq.horario"));
    }

    @Test
    void bytesAleatoriosVaoParaADlq() throws Exception {
        byte[] lixo = new byte[64];
        new Random(42).nextBytes(lixo);
        lixo[0] = 0;
        Bruto b = new Bruto("cdc.core.contrato", 0, 11L, "k".getBytes(), lixo);
        Saida s = processar(b);
        assertTrue(s.eventos().isEmpty());
        assertDlq(s.dlq().get(0), b);
    }

    @Test
    void byteMagicoErradoVaiParaADlq() throws Exception {
        Bruto bom = Fixtures.mensagem("contrato", "c", null, Fixtures.contrato(1L, BigDecimal.ONE), TS, 1L, 12L);
        byte[] valor = bom.valor.clone();
        valor[0] = 1;
        Bruto b = new Bruto("cdc.core.contrato", 0, 12L, bom.chave, valor);
        Saida s = processar(b);
        assertDlq(s.dlq().get(0), b);
        assertTrue(s.dlq().get(0).cabecalhos.get("dlq.erro").contains("mágico"));
    }

    @Test
    void idDeSchemaInexistenteVaiParaADlq() throws Exception {
        Bruto bom = Fixtures.mensagem("contrato", "c", null, Fixtures.contrato(1L, BigDecimal.ONE), TS, 1L, 13L);
        byte[] valor = bom.valor.clone();
        ByteBuffer.wrap(valor).putInt(1, 99_999);
        Bruto b = new Bruto("cdc.core.contrato", 0, 13L, bom.chave, valor);
        Saida s = processar(b);
        assertTrue(s.eventos().isEmpty());
        assertDlq(s.dlq().get(0), b);
    }

    @Test
    void cabecalhosDeInjecaoSeguemParaADlq() throws Exception {
        Bruto b = new Bruto("cdc.core.contrato", 0, 14L, null, new byte[] {9, 9});
        b.cabecalhos.put("creditpulse.injetado", "DQ-01");
        MensagemKafka m = processar(b).dlq().get(0);
        assertEquals("DQ-01", m.cabecalhos.get("creditpulse.injetado"));
    }
}
