package br.creditpulse.flink.comum;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import org.junit.jupiter.api.Test;

class AlcanceDaLeituraTest {

    private static final long[] DEZ = {0, 10};

    @Test
    void aParticaoMaisAtrasadaSeguraOWatermark() {
        AlcanceDaLeitura a = new AlcanceDaLeitura(2_000, Map.of(), Map.of("cal", DEZ, "parcela", DEZ));
        a.leu("cal", 5, 900_000L);
        assertEquals(Long.MIN_VALUE, a.watermark(), "a parcela ainda não foi lida");
        a.leu("parcela", 0, 100_000L);
        assertEquals(100_000 - 2_000 - 1, a.watermark());
        a.leu("cal", 9, 999_000L);
        assertEquals(100_000 - 2_000 - 1, a.watermark(), "terminar o calendário não adianta nada");
        assertFalse(a.emDia());
        a.leu("parcela", 9, 950_000L);
        assertTrue(a.emDia());
    }

    @Test
    void soContaOQueFaltavaNaSubida() {
        AlcanceDaLeitura a = new AlcanceDaLeitura(0, Map.of("lida", 9L, "parte", 4L),
                Map.of("lida", DEZ, "parte", DEZ, "vazia", new long[] {0, 0},
                        "expirada", new long[] {10, 10}));
        assertEquals(1, a.particoesFaltando());
        a.leu("parte", 9, 1L);
        assertTrue(a.emDia());
    }

    @Test
    void mensagemSemEventoNoFimTambemTerminaAParticao() {
        AlcanceDaLeitura a = new AlcanceDaLeitura(0, Map.of(), Map.of("p", DEZ));
        a.leu("p", 9, null);
        assertTrue(a.emDia());
    }
}
