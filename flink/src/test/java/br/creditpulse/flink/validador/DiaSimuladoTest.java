package br.creditpulse.flink.validador;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import br.creditpulse.flink.comum.Evento;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedBroadcastOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** O dia simulado de cada evento a partir dos fechamentos D1 e D2. */
class DiaSimuladoTest {

    private static final long D1 = LocalDate.of(2026, 3, 1).toEpochDay();
    private static final long D2 = LocalDate.of(2026, 3, 2).toEpochDay();
    private static final long FECHA_D1 = 10_000L;
    private static final long FECHA_D2 = 20_000L;

    private KeyedBroadcastOperatorTestHarness<Integer, Evento, Fechamento, Evento> h;

    @BeforeEach
    void abrir() throws Exception {
        h = ProcessFunctionTestHarnesses.forKeyedBroadcastProcessFunction(new DiaSimulado(),
                DiaSimulado::balde, Types.INT, DiaSimulado.FECHAMENTOS);
        h.open();
    }

    private static Evento evento(long id, String op, long commitEm) {
        Evento e = new Evento();
        e.tabela = "parcela";
        e.op = op;
        e.commitEm = commitEm;
        e.lsn = commitEm;
        e.colunas.putAll(Map.of("parcela_id", String.valueOf(id)));
        return e;
    }

    private void fechar(long dia, long commitEm) throws Exception {
        h.processBroadcastElement(new Fechamento(dia, commitEm, false), commitEm);
    }

    /** As duas entradas vêm do mesmo fluxo: o watermark avança nas duas. */
    private void marca(long t) throws Exception {
        h.processWatermark(new Watermark(t));
        h.processBroadcastWatermark(new Watermark(t));
    }

    private List<Evento> saida() {
        return h.extractOutputValues();
    }

    @Test
    void eventoAntesDoFechamentoDeD1CaiEmD1() throws Exception {
        fechar(D1, FECHA_D1);
        fechar(D2, FECHA_D2);
        h.processElement(new StreamRecord<>(evento(1, "u", 9_000L), 9_000L));
        marca(30_000L);
        assertEquals(D1, saida().get(0).diaSimulado);
    }

    @Test
    void eventoComOMesmoCommitDoFechamentoDeD2CaiEmD2() throws Exception {
        fechar(D1, FECHA_D1);
        fechar(D2, FECHA_D2);
        h.processElement(new StreamRecord<>(evento(1, "u", FECHA_D2), FECHA_D2));
        marca(30_000L);
        assertEquals(D2, saida().get(0).diaSimulado);
    }

    @Test
    void eventoDepoisDoUltimoFechamentoCaiNoDiaAberto() throws Exception {
        fechar(D1, FECHA_D1);
        fechar(D2, FECHA_D2);
        h.processElement(new StreamRecord<>(evento(1, "c", 25_000L), 25_000L));
        marca(30_000L);
        assertEquals(D2 + 1, saida().get(0).diaSimulado);
    }

    @Test
    void eventoQueChegaAntesDoCalendarioDentroDoAtrasoRecebeODiaCerto() throws Exception {
        fechar(D1, FECHA_D1);
        // O evento de D2 chega antes da linha do calendário que fecha D2.
        h.processElement(new StreamRecord<>(evento(1, "u", 19_000L), 19_000L));
        marca(17_000L); // atraso de 2 s: ainda segura o evento
        assertTrue(saida().isEmpty());
        fechar(D2, FECHA_D2);
        marca(FECHA_D2 + 2_000L);
        assertEquals(D2, saida().get(0).diaSimulado);
    }

    @Test
    void linhasDoRetratoRecebemODiaAberto() throws Exception {
        h.processBroadcastElement(new Fechamento(D1, 50_000L, true), 50_000L);
        h.processBroadcastElement(new Fechamento(D2, 50_000L, true), 50_000L);
        h.processElement(new StreamRecord<>(evento(1, "r", 50_000L), 50_000L));
        marca(60_000L);
        assertEquals(D2 + 1, saida().get(0).diaSimulado);
    }

    /** Duas chaves diferentes no mesmo balde. */
    private static long[] mesmoBalde() {
        int alvo = DiaSimulado.balde(evento(1, "u", 0));
        for (long id = 2; ; id++) {
            if (DiaSimulado.balde(evento(id, "u", 0)) == alvo) {
                return new long[] {1, id};
            }
        }
    }

    @Test
    void umTemporizadorPorBaldeLiberaCadaEventoNaSuaVez() throws Exception {
        long[] ids = mesmoBalde();
        fechar(D1, FECHA_D1);
        // O segundo chega antes e com commit maior: o temporizador do balde volta para o menor.
        h.processElement(new StreamRecord<>(evento(ids[1], "u", 25_000L), 25_000L));
        h.processElement(new StreamRecord<>(evento(ids[0], "u", 8_000L), 8_000L));
        assertEquals(1, h.numEventTimeTimers(), "um temporizador ativo por balde");
        marca(12_000L);
        assertEquals(1, saida().size());
        assertEquals(8_000L, saida().get(0).commitEm);
        assertEquals(1, h.numEventTimeTimers(), "reagendado para o próximo pendente");
        marca(30_000L);
        assertEquals(2, saida().size());
        assertEquals(25_000L, saida().get(1).commitEm);
        assertEquals(0, h.numEventTimeTimers());
    }

    @Test
    void eventosDaMesmaChaveSaemNaOrdemDoCommit() throws Exception {
        fechar(D1, FECHA_D1);
        h.processElement(new StreamRecord<>(evento(1, "u", 8_000L), 8_000L));
        h.processElement(new StreamRecord<>(evento(1, "u", 7_000L), 7_000L));
        marca(30_000L);
        List<Evento> s = saida();
        assertEquals(7_000L, s.get(0).commitEm);
        assertEquals(8_000L, s.get(1).commitEm);
    }

    private static Evento proposta(long id, int particao, long commitEm) {
        Evento e = new Evento();
        e.tabela = "proposta";
        e.op = "c";
        e.commitEm = commitEm;
        e.lsn = commitEm;
        e.origemParticao = particao;
        e.colunas.put("proposta_id", String.valueOf(id));
        return e;
    }

    /** ADR 012, decisão 15: um salto do watermark libera muitas propostas, de chaves diferentes. */
    @Test
    void propostasDeCadaParticaoSaemNaOrdemDoCommitNumSaltoDoWatermark() throws Exception {
        fechar(D1, 1L);
        long id = 0;
        for (long t = 1_000L; t < 11_000L; t += 50L) {
            Evento p = proposta(70_000L + id, (int) (id % 3), t);
            h.processElement(new StreamRecord<>(p, t));
            // Pagamentos e parcelas no meio: são eles que abrem os temporizadores dos outros baldes.
            h.processElement(new StreamRecord<>(evento(id, "u", t), t));
            id++;
        }
        marca(30_000L);
        long[] ultimo = new long[3];
        int propostas = 0;
        for (Evento e : saida()) {
            if ("proposta".equals(e.tabela)) {
                assertTrue(e.commitEm > ultimo[e.origemParticao], "fora de ordem: " + e);
                ultimo[e.origemParticao] = e.commitEm;
                propostas++;
            }
        }
        assertEquals(200, propostas);
    }
}
