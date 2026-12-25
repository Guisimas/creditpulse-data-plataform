package br.creditpulse.flink.comum;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.time.LocalDate;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Vetores de flink/README.md: os mesmos que o Python (uuid.uuid5) produz. */
class IdsTest {

    @Test
    void namespaceEhUuid5DoDnsCreditpulseFlink() {
        UUID dns = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c8");
        assertEquals(Ids.NAMESPACE, Ids.v5(dns, "creditpulse.flink"));
    }

    @Test
    void eventoIdDoVetorConhecido() {
        assertEquals("c253c35c-28a2-5f41-bb49-b7a51280acae",
                Ids.eventoId(123L, LocalDate.of(2026, 3, 15), "31_60"));
    }

    @Test
    void alertaIdDeFaixaDoVetorConhecido() {
        assertEquals("78c4b0da-a773-5277-b93e-a8193882c00d",
                Ids.alertaId("FAIXA_ATRASO", "contrato:123", "2026-03-15"));
    }

    @Test
    void alertaIdDeVelocityDoVetorConhecido() {
        assertEquals("0b3c2243-c656-515d-b968-cf78449d80e4",
                Ids.alertaId("VELOCITY_CHECK", "cpf:42", "2026-03-15T10:00:00"));
    }

    @Test
    void idsSaoVersao5EDeterministicos() {
        UUID id = UUID.fromString(Ids.eventoId(1L, LocalDate.of(2026, 1, 1), "1_30"));
        assertEquals(5, id.version());
        assertEquals(2, id.variant());
        assertEquals(id.toString(), Ids.eventoId(1L, LocalDate.of(2026, 1, 1), "1_30"));
        assertNotEquals(id.toString(), Ids.eventoId(1L, LocalDate.of(2026, 1, 2), "1_30"));
    }

    @ParameterizedTest
    @CsvSource({"0,em_dia", "1,1_30", "30,1_30", "31,31_60", "60,31_60", "61,61_90", "90,61_90",
            "91,mais_90", "-3,em_dia"})
    void faixaDeNosLimites(int dias, String faixa) {
        assertEquals(faixa, Faixas.faixaDe(dias));
    }

    @ParameterizedTest
    @CsvSource({"em_dia,em_dia", "1_30,atraso_1_30", "31_60,atraso_31_60", "61_90,atraso_61_90",
            "mais_90,mais_90"})
    void rotuloESimboloVaoEVoltam(String rotulo, String simbolo) {
        assertEquals(simbolo, Faixas.simbolo(rotulo));
        assertEquals(rotulo, Faixas.rotulo(simbolo));
        assertEquals(rotulo, Faixas.rotulo(rotulo));
    }

    @Test
    void funcoesSqlUsamAsMesmasRegras() {
        assertEquals("c253c35c-28a2-5f41-bb49-b7a51280acae",
                new Funcoes.EventoIdFn().eval(123L, LocalDate.of(2026, 3, 15), "atraso_31_60"));
        assertEquals("mais_90", new Funcoes.FaixaDeFn().eval(91));
        assertEquals("1_30", new Funcoes.FaixaDeFn().eval("atraso_1_30"));
        assertEquals("78c4b0da-a773-5277-b93e-a8193882c00d",
                new Funcoes.AlertaIdFn().eval("FAIXA_ATRASO", "contrato:123", "2026-03-15"));
    }
}
