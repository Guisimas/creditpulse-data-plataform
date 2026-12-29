package br.creditpulse.flink.comum;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.junit.jupiter.api.Test;

class AvancoOciosoTest {

    private static long agora;

    private static final class Saida implements WatermarkOutput {
        final List<Long> marcas = new ArrayList<>();

        @Override
        public void emitWatermark(Watermark w) {
            marcas.add(w.getTimestamp());
        }

        int ociosas;

        @Override
        public void markIdle() {
            ociosas++;
        }

        @Override
        public void markActive() {}

        long ultima() {
            return marcas.get(marcas.size() - 1);
        }
    }

    @Test
    void aoVivoSegueOAtrasoESemEventosLiberaOsUltimos() {
        agora = 1_000_000;
        AvancoOcioso<String> g = new AvancoOcioso<>(2_000, 30_000, () -> agora);
        Saida s = new Saida();
        g.onPeriodicEmit(s);
        assertEquals(List.of(), s.marcas, "sem eventos ainda: nenhum watermark");

        // Ao vivo: o commit_em anda junto com o relógio (captura de ~1 s).
        for (int i = 0; i < 100; i++) {
            g.onEvent("c", 999_000, s);
        }
        g.onPeriodicEmit(s);
        assertEquals(999_000 - 2_000 - 1, s.ultima());

        agora += 29_000; // ainda dentro da ociosidade: não anda
        g.onPeriodicEmit(s);
        assertEquals(999_000 - 2_000 - 1, s.ultima());

        agora += 1_000; // 30 s parado: libera os últimos
        g.onPeriodicEmit(s);
        assertEquals(1_000_000, s.ultima());

        agora += 10_000; // e passa a andar com o relógio
        g.onPeriodicEmit(s);
        assertEquals(1_010_000, s.ultima());

        // Volta o fluxo: o watermark nunca recua e retoma o atraso fixo quando o passa.
        g.onEvent("c", 1_005_000, s);
        g.onPeriodicEmit(s);
        assertEquals(1_010_000, s.ultima());
        g.onEvent("c", 1_040_000, s);
        g.onPeriodicEmit(s);
        assertEquals(1_040_000 - 2_000 - 1, s.ultima());
    }

    @Test
    void duasEsperasSeguidasDeixamFolgaNoLimiteDoPagamentoIsolado() {
        // Validador e posição esperam uma vez cada; o checkpoint que libera a transição leva até 30 s.
        long espera = 2 * Ambiente.OCIOSIDADE.toMillis() + Ambiente.CHECKPOINT.toMillis();
        assertEquals(50_000, espera, "o limite do pagamento isolado é de 60 s");
    }

    @Test
    void depoisDeUmBacklogAntigoAlcancaORelogioSemCarregarOAtraso() {
        agora = 5_000_000;
        AvancoOcioso<String> g = new AvancoOcioso<>(2_000, 30_000, () -> agora);
        Saida s = new Saida();
        // O retrato capturado 20 min antes, lido de uma vez.
        for (int i = 0; i < 100; i++) {
            g.onEvent("r", 3_800_000, s);
        }
        g.onPeriodicEmit(s);
        assertEquals(3_800_000 - 2_000 - 1, s.ultima(), "durante o backlog segue os eventos");

        agora += 30_000;
        g.onPeriodicEmit(s);
        // A regra antiga (máximo + parado - ociosidade) daria 3.800.000: um evento ao vivo de agora
        // esperaria os 20 min do backlog (ADR 012, decisão 12).
        assertEquals(5_000_000, s.ultima(), "parado: o relógio, não a idade do backlog");
    }

    @Test
    void semEventoDesdeOReinicioAndaComORelogioSemFicarOciosa() {
        agora = 2_000_000;
        AvancoOcioso<String> g = new AvancoOcioso<>(2_000, 30_000, () -> agora);
        Saida s = new Saida();
        g.onPeriodicEmit(s);
        agora += 29_000;
        g.onPeriodicEmit(s);
        assertEquals(List.of(), s.marcas, "dentro da ociosidade ainda espera");
        agora += 1_000;
        g.onPeriodicEmit(s);
        assertEquals(2_000_000, s.ultima(), "30 s sem nada desde o reinício: agora - ociosidade");
        agora += 5_000;
        g.onPeriodicEmit(s);
        assertEquals(2_005_000, s.ultima(), "e segue o relógio");
        // Nunca ociosa: com todas as subtarefas ociosas, o watermark do operador pararia
        // (ADR 012, decisão 12).
        assertEquals(0, s.ociosas);

        g.onEvent("c", 2_034_000, s); // o primeiro evento passa a valer o atraso fixo
        g.onPeriodicEmit(s);
        assertEquals(2_034_000 - 2_000 - 1, s.ultima());
        g.onEvent("c", 1_990_000, s); // um evento antigo não faz o watermark recuar
        g.onPeriodicEmit(s);
        assertEquals(2_034_000 - 2_000 - 1, s.ultima());
    }
}
