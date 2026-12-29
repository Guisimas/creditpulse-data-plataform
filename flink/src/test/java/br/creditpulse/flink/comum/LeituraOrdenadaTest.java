package br.creditpulse.flink.comum;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

/** O watermark na subida com acúmulo, na retomada e ao vivo. O offset faz as vezes de commit_em / 1000. */
class LeituraOrdenadaTest {

    private static OneInputStreamOperatorTestHarness<Bruto, Evento> abrir(
            Map<String, LimitesDosTopicos.Limite> limites, OperatorSubtaskState estado) throws Exception {
        var h = new OneInputStreamOperatorTestHarness<>(new LeituraOrdenada((b, saida) -> {
            if (b.valor != null) {
                Evento e = new Evento();
                e.commitEm = b.timestamp;
                saida.collect(e);
            }
        }, 2_000, () -> limites));
        h.setProcessingTime(1_000_000);
        h.setup();
        if (estado != null) {
            h.initializeState(estado);
        }
        h.open();
        return h;
    }

    private static LimitesDosTopicos.Limite limite(long fim, long comitado) {
        return new LimitesDosTopicos.Limite(0, fim, comitado);
    }

    private static void ler(OneInputStreamOperatorTestHarness<Bruto, Evento> h, String topico, long offset,
            long commit) throws Exception {
        Bruto b = new Bruto(topico, 0, offset, null, new byte[0]);
        b.timestamp = commit;
        h.processElement(new StreamRecord<>(b));
    }

    /** O último watermark emitido depois de o relógio andar {@code ms}. */
    private static long marca(OneInputStreamOperatorTestHarness<Bruto, Evento> h, long ms) throws Exception {
        h.setProcessingTime(h.getProcessingTime() + ms);
        long ultimo = Long.MIN_VALUE;
        for (Object o : h.getOutput()) {
            if (o instanceof Watermark w) {
                assertTrue(w.getTimestamp() > ultimo, "o watermark nunca volta");
                ultimo = w.getTimestamp();
            }
        }
        return ultimo;
    }

    @Test
    void comAcumuloEsperaAParticaoAtrasadaEDepoisSegueOFluxo() throws Exception {
        try (var h = abrir(Map.of("cal|0", limite(2, -1), "parcela|0", limite(3, -1)), null)) {
            ler(h, "cal", 0, 500_000);
            ler(h, "cal", 1, 900_000);
            assertEquals(Long.MIN_VALUE, marca(h, 15_000), "parado há mais que a ociosidade, mas falta ler");
            ler(h, "parcela", 0, 100_000);
            assertEquals(97_999, marca(h, 300));
            ler(h, "parcela", 2, 990_000);
            assertEquals(987_999, marca(h, 300));
            assertEquals(1_000_000 + 15_600 + 10_000 - 10_000, marca(h, 10_000), "parado: segue o relógio");
        }
    }

    @Test
    void aRetomadaContaDaPosicaoGuardada() throws Exception {
        OperatorSubtaskState estado;
        var fins = Map.of("cal|0", limite(2, -1), "parcela|0", limite(3, -1));
        try (var h = abrir(fins, null)) {
            ler(h, "cal", 1, 500_000);
            ler(h, "parcela", 1, 100_000);
            estado = h.snapshot(1, 1);
        }
        try (var h = abrir(fins, estado)) {
            assertEquals(Long.MIN_VALUE, marca(h, 300));
            ler(h, "parcela", 2, 600_000);
            assertEquals(597_999, marca(h, 300), "o calendário já estava lido");
        }
    }

    @Test
    void semEstadoContaDoOffsetConfirmadoPeloGrupo() throws Exception {
        try (var h = abrir(Map.of("cal|0", limite(2, 2), "parcela|0", limite(3, 2)), null)) {
            ler(h, "parcela", 2, 600_000);
            assertEquals(597_999, marca(h, 300));
        }
    }

    @Test
    void desisteDeUmaParticaoQueNuncaChega() throws Exception {
        try (var h = abrir(Map.of("p|0", limite(2, -1)), null)) {
            assertEquals(Long.MIN_VALUE, marca(h, 59_000));
            marca(h, 1_200);
            assertTrue(marca(h, 10_000) > 0, "daí em diante, vale a ociosidade de sempre");
        }
    }

    @Test
    void osEventosSaemComOTempoDoBanco() throws Exception {
        try (var h = abrir(Map.of(), null)) {
            ler(h, "p", 0, 123_000);
            List<StreamRecord<? extends Evento>> saida = h.extractOutputStreamRecords();
            assertEquals(123_000, saida.get(0).getTimestamp());
        }
    }
}
