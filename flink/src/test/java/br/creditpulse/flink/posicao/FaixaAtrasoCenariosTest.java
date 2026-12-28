package br.creditpulse.flink.posicao;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import br.creditpulse.flink.comum.EventoDominio;
import br.creditpulse.flink.comum.Ids;
import java.time.LocalDate;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Transições de faixa e alerta FAIXA_ATRASO. */
class FaixaAtrasoCenariosTest {

    private static final String FAIXA = "credito.contrato.faixa_atraso.v1";
    private static final String ALERTA = "credito.alerta.v1";

    /** Contrato com a vencida de 2026-03-01; fecha dia a dia até 2026-06-05 e devolve o cenário. */
    private static Cenario envelhecer(String inicioRetrato) throws Exception {
        Cenario c = new Cenario();
        c.fecharRetrato(inicioRetrato);
        c.enviar(c.contrato("r", 500L, "1000.00", "ativo"));
        c.enviar(c.parcela("r", 500L, 10, "2026-03-01", "vencida"));
        c.marca(600L);
        LocalDate d = LocalDate.parse(inicioRetrato).plusDays(1);
        while (!d.isAfter(LocalDate.parse("2026-06-05"))) {
            long t = c.proximo();
            c.fechar(d.toString(), t, true);
            c.marca(t);
            d = d.plusDays(1);
        }
        return c;
    }

    @Test
    void comecandoEmUmATrintaGeraTresTransicoesNasDatasCertas() throws Exception {
        Cenario c = envelhecer("2026-03-10");
        List<EventoDominio> t = c.dominio(FAIXA);
        assertEquals(3, t.size());
        assertEquals((int) LocalDate.parse("2026-04-01").toEpochDay(), t.get(0).campos.get("data_referencia"));
        assertEquals("atraso_31_60", t.get(0).campos.get("faixa_nova"));
        assertEquals("atraso_1_30", t.get(0).campos.get("faixa_anterior"));
        assertEquals((int) LocalDate.parse("2026-05-01").toEpochDay(), t.get(1).campos.get("data_referencia"));
        assertEquals((int) LocalDate.parse("2026-05-31").toEpochDay(), t.get(2).campos.get("data_referencia"));
        assertEquals("mais_90", t.get(2).campos.get("faixa_nova"));
        assertEquals(Ids.eventoId(1L, LocalDate.parse("2026-05-31"), "mais_90"), t.get(2).id);
    }

    @Test
    void comecandoEmDiaGeraQuatroTransicoes() throws Exception {
        Cenario c = envelhecer("2026-02-28");
        List<EventoDominio> t = c.dominio(FAIXA);
        assertEquals(4, t.size());
        assertEquals("em_dia", t.get(0).campos.get("faixa_anterior"));
        assertEquals((int) LocalDate.parse("2026-03-02").toEpochDay(), t.get(0).campos.get("data_referencia"));
    }

    @Test
    void umUnicoAlertaCriticoNaEntradaEmMaisDeNoventa() throws Exception {
        Cenario c = envelhecer("2026-03-10");
        List<EventoDominio> a = c.dominio(ALERTA);
        assertEquals(1, a.size());
        assertEquals("CRITICO", a.get(0).campos.get("severidade"));
        assertEquals("FAIXA_ATRASO", a.get(0).campos.get("tipo"));
        assertEquals("contrato", a.get(0).campos.get("entidade_tipo"));
        assertEquals(Ids.alertaId("FAIXA_ATRASO", "contrato:1", "2026-05-31"), a.get(0).id);
    }

    @Test
    void pagarAAtrasadaVoltaParaEmDia() throws Exception {
        Cenario c = new Cenario();
        c.fecharRetrato("2026-03-10");
        c.enviar(c.contrato("r", 500L, "1000.00", "ativo"));
        c.enviar(c.parcela("r", 500L, 10, "2026-03-01", "vencida"));
        c.marca(600L);
        long t = c.proximo();
        c.enviar(c.parcela("u", t, 10, "2026-03-01", "paga_atraso"));
        c.marca(t);
        List<EventoDominio> tr = c.dominio(FAIXA);
        assertEquals(1, tr.size());
        assertEquals("atraso_1_30", tr.get(0).campos.get("faixa_anterior"));
        assertEquals("em_dia", tr.get(0).campos.get("faixa_nova"));
    }

    @Test
    void fechamentoSemMudancaDeFaixaERetratoNaoGeramEvento() throws Exception {
        Cenario c = new Cenario();
        c.fecharRetrato("2026-03-10");
        c.enviar(c.contrato("r", 500L, "1000.00", "ativo"));
        c.marca(550L);
        c.enviar(c.parcela("r", 560L, 10, "2026-03-01", "vencida")); // retrato muda a faixa
        c.marca(600L);
        long t = c.proximo();
        c.fechar("2026-03-11", t, true);
        c.marca(t);
        assertTrue(c.dominio(FAIXA).isEmpty());
    }

    @Test
    void reprocessarGeraOMesmoEventoId() throws Exception {
        String a = envelhecer("2026-03-10").dominio(FAIXA).get(1).id;
        String b = envelhecer("2026-03-10").dominio(FAIXA).get(1).id;
        assertEquals(a, b);
    }

    @Test
    void fechamentoComMilharesDeParcelasNaoGeraTransicaoIntermediaria() throws Exception {
        Cenario c = new Cenario();
        c.fecharRetrato("2026-03-01");
        c.enviar(c.contrato("r", 500L, "1000.00", "ativo"));
        c.enviar(c.parcela("r", 500L, 1, "2026-01-01", "vencida"));
        c.marca(600L);
        long t = c.proximo();
        // Na mesma transação: paga a antiga (volta a em dia) e vencem 3.000 parcelas novas de hoje.
        c.enviar(c.parcela("u", t, 1, "2026-01-01", "paga_atraso"));
        for (int i = 0; i < 3_000; i++) {
            c.enviar(c.parcela("u", t, 100 + i, "2026-03-01", "vencida"));
        }
        c.fechar("2026-03-02", t, true);
        c.marca(t);
        List<EventoDominio> tr = c.dominio(FAIXA);
        assertEquals(1, tr.size());
        assertEquals("atraso_1_30", tr.get(0).campos.get("faixa_nova"));
    }

    /** 40 dias com um pagamento no meio; {@code acumulado}: tudo lido antes de o watermark andar. */
    private static Cenario quarentaDias(boolean acumulado) throws Exception {
        Cenario c = new Cenario();
        c.fecharRetrato("2026-03-10");
        c.enviar(c.contrato("r", 500L, "1000.00", "ativo"));
        c.enviar(c.parcela("r", 500L, 10, "2026-03-01", "vencida"));
        c.enviar(c.parcela("r", 500L, 11, "2026-04-01", "aberta"));
        LocalDate d = LocalDate.parse("2026-03-11");
        for (int i = 0; i < 40; i++, d = d.plusDays(1)) {
            long t = c.proximo();
            c.fechar(d.toString(), t, true);
            if (i == 25) {
                c.enviar(c.parcela("u", t + 300, 10, "2026-03-01", "paga_atraso"));
                c.enviar(c.parcela("u", t + 300, 11, "2026-04-01", "vencida"));
            }
            if (!acumulado) {
                c.marca(t + 500);
            }
        }
        c.marca(c.proximo());
        return c;
    }

    @Test
    void lerUmAcumuloDaOMesmoResultadoQueAoVivo() throws Exception {
        Cenario aoVivo = quarentaDias(false);
        Cenario acumulado = quarentaDias(true);
        List<String> ids = aoVivo.dominio(FAIXA).stream().map(d -> d.id).toList();
        assertEquals(2, ids.size(), "31_60 e, com o pagamento, de volta a 1_30");
        assertEquals(ids, acumulado.dominio(FAIXA).stream().map(d -> d.id).toList());
        assertEquals(aoVivo.posicoes().stream().map(p -> p.dataReferencia + "|" + p.diasAtraso).toList(),
                acumulado.posicoes().stream().map(p -> p.dataReferencia + "|" + p.diasAtraso).toList());
    }
}
