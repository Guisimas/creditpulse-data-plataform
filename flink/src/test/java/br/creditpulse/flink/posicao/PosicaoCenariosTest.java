package br.creditpulse.flink.posicao;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Cálculo da posição por contrato. */
class PosicaoCenariosTest {

    @Test
    void diasDeAtrasoContamDaVencidaMaisAntigaComPisoZero() {
        long ref = Cenario.dia("2026-03-15");
        List<Parcela> ps = List.of(new Parcela(Cenario.dia("2026-03-10"), "vencida", BigDecimal.TEN, BigDecimal.ZERO),
                new Parcela(Cenario.dia("2026-02-10"), "vencida", BigDecimal.TEN, BigDecimal.ZERO),
                new Parcela(Cenario.dia("2026-01-10"), "paga_atraso", BigDecimal.TEN, BigDecimal.TEN));
        assertEquals(33, Calculo.diasAtraso(ref, ps));
        assertEquals(0, Calculo.diasAtraso(ref, List.of(
                new Parcela(Cenario.dia("2026-04-10"), "aberta", BigDecimal.TEN, BigDecimal.ZERO))));
        assertEquals(0, Calculo.diasAtraso(ref, List.of(
                new Parcela(Cenario.dia("2026-03-20"), "vencida", BigDecimal.TEN, BigDecimal.ZERO))));
    }

    @Test
    void provisaoEhExataComHalfEven() {
        assertEquals(new BigDecimal("0.02"), Calculo.provisao(new BigDecimal("4.50"), "em_dia",
                Cenario.PERCENTUAIS)); // 0.0225 → 0.02
        assertEquals(new BigDecimal("0.04"), Calculo.provisao(new BigDecimal("7.50"), "em_dia",
                Cenario.PERCENTUAIS)); // 0.0375 → 0.04
        assertEquals(new BigDecimal("9999999999.99"), Calculo.provisao(new BigDecimal("9999999999.99"),
                "mais_90", Cenario.PERCENTUAIS));
    }

    @Test
    void posicaoComFaixaProvisaoEReferencia() throws Exception {
        Cenario c = new Cenario();
        c.fecharRetrato("2026-03-01");
        c.enviar(c.contrato("r", 500L, "1000.00", "ativo"));
        c.enviar(c.parcela("r", 500L, 10, "2026-02-10", "vencida"));
        c.marca(10_000L);
        Posicao p = c.ultima();
        assertEquals(19, p.diasAtraso);
        assertEquals("1_30", p.faixaAtraso);
        assertEquals(new BigDecimal("30.00"), p.provisaoEstimada);
        assertEquals(Cenario.dia("2026-03-01"), p.dataReferencia);
        assertEquals("pessoal", p.modalidade);
        assertEquals("SP", p.uf);
        assertEquals("2026-01", p.safra);
        assertEquals(new BigDecimal("100.00"), p.qtdParcelasAbertasValor);
    }

    @Test
    void pagamentoParcialMantemEPagarAMaisAntigaPassaParaASeguinte() throws Exception {
        Cenario c = new Cenario();
        c.fecharRetrato("2026-03-01");
        c.enviar(c.contrato("r", 500L, "1000.00", "ativo"));
        c.enviar(c.parcela("r", 500L, 10, "2026-01-20", "vencida"));
        c.enviar(c.parcela("r", 500L, 11, "2026-02-20", "vencida"));
        c.marca(1_000L);
        assertEquals(40, c.ultima().diasAtraso);
        // Pagamento parcial: a parcela continua vencida.
        long t = c.proximo();
        c.enviar(c.contrato("u", t, "990.00", "ativo"));
        c.marca(t);
        assertEquals(40, c.ultima().diasAtraso);
        // Paga a mais antiga: conta da seguinte.
        t = c.proximo();
        c.enviar(c.parcela("u", t, 10, "2026-01-20", "paga_atraso"));
        c.enviar(c.contrato("u", t, "900.00", "ativo"));
        c.marca(t);
        assertEquals(9, c.ultima().diasAtraso);
    }

    @Test
    void fechamentoComMuitasParcelasGeraUmaPosicaoPorGrupo() throws Exception {
        Cenario c = new Cenario();
        c.fecharRetrato("2026-03-01");
        c.enviar(c.contrato("r", 500L, "1000.00", "ativo"));
        c.marca(600L);
        int antes = c.posicoes().size();
        long t = c.proximo();
        for (int i = 0; i < 2_000; i++) {
            c.enviar(c.parcela("u", t, 100 + i, "2026-03-02", "vencida"));
        }
        c.fechar("2026-03-02", t, true);
        c.marca(t + 2_000L);
        assertEquals(antes + 1, c.posicoes().size());
    }

    @Test
    void liquidadoEBaixadoMantemALinhaComOStatus() throws Exception {
        Cenario c = new Cenario();
        c.fecharRetrato("2026-03-01");
        c.enviar(c.contrato("r", 500L, "100.00", "ativo"));
        c.marca(600L);
        long t = c.proximo();
        c.enviar(c.contrato("u", t, "0.00", "liquidado"));
        c.marca(t);
        assertEquals("liquidado", c.ultima().status);
        t = c.proximo();
        c.enviar(c.contrato("u", t, "0.00", "baixado_prejuizo"));
        c.marca(t);
        assertEquals("baixado_prejuizo", c.ultima().status);
    }

    @Test
    void percentualAlteradoValeDoFechamentoSeguinte() throws Exception {
        Cenario c = new Cenario();
        c.fecharRetrato("2026-03-01");
        c.enviar(c.contrato("r", 500L, "1000.00", "ativo"));
        c.marca(600L);
        assertEquals(new BigDecimal("5.00"), c.ultima().provisaoEstimada);
        c.percentual("em_dia", "0.0100");
        long t = c.proximo();
        c.fechar("2026-03-02", t, true);
        c.marca(t);
        assertEquals(new BigDecimal("10.00"), c.ultima().provisaoEstimada);
        assertEquals(Cenario.dia("2026-03-02"), c.ultima().dataReferencia);
    }

    @Test
    void tiqueDoFechamentoEnvelheceOAtrasoSemEventoDoContrato() throws Exception {
        Cenario c = new Cenario();
        c.fecharRetrato("2026-03-01");
        c.enviar(c.contrato("r", 500L, "1000.00", "ativo"));
        c.enviar(c.parcela("r", 500L, 10, "2026-02-25", "vencida"));
        c.marca(600L);
        assertEquals(4, c.ultima().diasAtraso);
        long t = c.proximo();
        c.fechar("2026-03-02", t, true);
        c.marca(t);
        assertEquals(5, c.ultima().diasAtraso);
    }

    @Test
    void tiqueSoPublicaNoInternoQuandoMudaCampoDoCarteira() throws Exception {
        Cenario c = new Cenario();
        c.fecharRetrato("2026-03-01");
        c.enviar(c.contrato("r", 500L, "1000.00", "ativo"));
        c.marca(600L);
        assertEquals(1, c.internas().size());
        // Em dia: o tique só muda a data de referência. O serving recebe, o interno não.
        long t = c.proximo();
        c.fechar("2026-03-02", t, true);
        c.marca(t);
        assertEquals(2, c.posicoes().size());
        assertEquals(Cenario.dia("2026-03-02"), c.ultima().dataReferencia);
        assertEquals(1, c.internas().size());
        // Uma parcela vencida muda os dias de atraso: publica.
        long t2 = c.proximo();
        c.enviar(c.parcela("u", t2, 10, "2026-03-01", "vencida"));
        c.marca(t2);
        assertEquals(2, c.internas().size());
        assertEquals(c.ultima().diasAtraso, c.internas().get(1).diasAtraso);
    }

    @Test
    void tiqueRepetidoDeFechamentoAntigoNaoVoltaODia() throws Exception {
        Cenario c = new Cenario();
        c.fecharRetrato("2026-03-01");
        c.enviar(c.contrato("r", 500L, "1000.00", "ativo"));
        c.enviar(c.parcela("r", 500L, 10, "2026-02-25", "vencida"));
        c.marca(600L);
        long t1 = c.proximo();
        c.fechar("2026-03-02", t1, true);
        c.marca(t1);
        long t2 = c.proximo();
        c.fechar("2026-03-03", t2, true);
        c.marca(t2);
        assertEquals(Cenario.dia("2026-03-03"), c.ultima().dataReferencia);
        assertEquals(6, c.ultima().diasAtraso);
        int n = c.posicoes().size();
        // O validador entrega "pelo menos uma vez": o fechamento de 02/03 chega de novo.
        c.fechar("2026-03-02", t1, true);
        c.marca(t2 + 1_000L);
        assertEquals(n, c.posicoes().size());
        assertEquals(Cenario.dia("2026-03-03"), c.ultima().dataReferencia);
    }

    /**
     * Com o fluxo parado, o watermark segue o relógio e os fechamentos chegam já atrasados. Atrasado
     * não é repetido: cada dia vale, e a faixa muda no dia certo.
     */
    @Test
    void fechamentosAtrasadosEmSequenciaValemCadaUmNoSeuDia() throws Exception {
        Cenario c = new Cenario();
        c.fecharRetrato("2026-03-01");
        c.enviar(c.contrato("r", 500L, "1000.00", "ativo"));
        c.enviar(c.parcela("r", 500L, 10, "2025-12-01", "vencida")); // 90 dias em 01/03
        c.marca(60_000L);
        assertEquals(90, c.ultima().diasAtraso);
        for (String dia : List.of("2026-03-02", "2026-03-03", "2026-03-04")) {
            c.fechar(dia, c.proximo(), true);
        }
        c.marca(60_200L);
        var transicoes = c.dominio("credito.contrato.faixa_atraso.v1");
        assertEquals(1, transicoes.size());
        assertEquals((int) Cenario.dia("2026-03-02"), transicoes.get(0).campos.get("data_referencia"));
        assertEquals(Cenario.dia("2026-03-04"), c.ultima().dataReferencia);
        assertEquals(93, c.ultima().diasAtraso);
    }

    /**
     * Os fechamentos atrasados cujo tique chega antes da referência: o tique espera por ela, e a faixa
     * muda no dia certo, não no do primeiro fechamento que por sorte chegou inteiro.
     */
    @Test
    void tiqueAtrasadoEsperaAReferenciaDoFechamento() throws Exception {
        Cenario c = new Cenario();
        c.fecharRetrato("2026-03-01");
        c.enviar(c.contrato("r", 500L, "1000.00", "ativo"));
        c.enviar(c.parcela("r", 500L, 10, "2025-12-01", "vencida")); // 90 dias em 01/03
        c.marca(60_000L);
        var primeiro = c.fecharSoComTique("2026-03-02", c.proximo());
        var segundo = c.fecharSoComTique("2026-03-03", c.proximo());
        c.marca(60_200L);
        assertEquals(90, c.ultima().diasAtraso);
        c.entregar(primeiro);
        c.marca(60_400L);
        assertEquals(91, c.ultima().diasAtraso);
        c.entregar(segundo);
        c.fechar("2026-03-04", c.proximo(), true);
        c.marca(60_600L);
        var transicoes = c.dominio("credito.contrato.faixa_atraso.v1");
        assertEquals(1, transicoes.size());
        assertEquals((int) Cenario.dia("2026-03-02"), transicoes.get(0).campos.get("data_referencia"));
        assertEquals(Cenario.dia("2026-03-04"), c.ultima().dataReferencia);
        assertEquals(93, c.ultima().diasAtraso);
        int n = c.posicoes().size();
        c.marca(60_800L);
        assertEquals(n, c.posicoes().size());
    }

    /** As linhas de uma transação podem chegar em dois pedaços, dos lados do watermark. */
    @Test
    void transacaoEmDoisPedacosFicaComOMaiorLsn() throws Exception {
        Cenario c = new Cenario();
        c.fecharRetrato("2026-03-10");
        c.enviar(c.contrato("r", 500L, "1000.00", "ativo"));
        c.enviar(c.parcela("r", 500L, 10, "2026-03-01", "vencida"));
        c.marca(600L);
        long t = c.proximo();
        var parcela = c.parcela("u", t, 10, "2026-03-01", "paga_atraso");
        var contrato = c.contrato("u", t, "900.00", "ativo"); // gravado depois da parcela
        c.enviar(contrato);
        c.marca(t);
        c.enviar(parcela);
        c.marca(t + 200L);
        assertEquals(0, c.ultima().diasAtraso);
        assertEquals(contrato.lsn, c.ultima().lsn);
    }

    /** Um evento de uma transação anterior, que chega atrasado, entra no estado sem voltar o dia. */
    @Test
    void eventoAtrasadoDeTransacaoAnteriorNaoVoltaAPosicao() throws Exception {
        Cenario c = new Cenario();
        c.fecharRetrato("2026-03-10");
        c.enviar(c.contrato("r", 500L, "1000.00", "ativo"));
        c.enviar(c.parcela("r", 500L, 10, "2026-03-01", "vencida"));
        c.marca(600L);
        long t1 = c.proximo();
        var parcela = c.parcela("u", t1, 10, "2026-03-01", "paga_atraso");
        long t2 = c.proximo();
        c.fechar("2026-03-11", t2, true);
        var contrato = c.contrato("u", t2, "900.00", "ativo");
        c.enviar(contrato);
        c.marca(t2);
        c.enviar(parcela);
        c.marca(t2 + 200L);
        assertEquals(0, c.ultima().diasAtraso);
        assertEquals(Cenario.dia("2026-03-11"), c.ultima().dataReferencia);
        assertEquals(contrato.lsn, c.ultima().lsn);
    }

    /** As parcelas de um contrato novo em dois pedaços: a atrasada tem offset menor e vale igual. */
    @Test
    void parcelaAtrasadaComOffsetMenorEntraNoEstado() throws Exception {
        Cenario c = new Cenario();
        c.fecharRetrato("2026-03-10");
        long t = c.proximo();
        var contrato = c.contrato("c", t, "200.00", "ativo");
        var primeira = c.parcela("c", t, 10, "2026-04-10", "aberta");
        var segunda = c.parcela("c", t, 11, "2026-05-10", "aberta");
        c.enviar(contrato);
        c.enviar(segunda);
        c.marca(t);
        c.enviar(primeira);
        c.marca(t + 200L);
        assertEquals(new BigDecimal("200.00"), c.ultima().qtdParcelasAbertasValor);
        assertEquals(new BigDecimal("200.00"),
                c.internas().get(c.internas().size() - 1).qtdParcelasAbertasValor);
    }

    @Test
    void repeticaoDeParcelaApagadaNaoAVoltaParaOEstado() throws Exception {
        Cenario c = new Cenario();
        c.fecharRetrato("2026-03-10");
        long t = c.proximo();
        c.enviar(c.contrato("c", t, "200.00", "ativo"));
        c.enviar(c.parcela("c", t, 10, "2026-04-10", "aberta"));
        var criada = c.parcela("c", t, 11, "2026-05-10", "aberta");
        c.enviar(criada.copia());
        c.marca(t);
        c.enviar(c.parcela("d", c.proximo(), 11, "2026-05-10", "aberta"));
        c.marca(c.proximo());
        assertEquals(new BigDecimal("100.00"), c.ultima().qtdParcelasAbertasValor);
        int n = c.posicoes().size();
        var repetida = criada.copia();
        repetida.origemOffset = 1_000L;
        c.enviar(repetida);
        c.marca(c.proximo());
        assertEquals(n, c.posicoes().size());
        assertEquals(new BigDecimal("100.00"), c.ultima().qtdParcelasAbertasValor);
    }

    /** Ao retomar, a captura grava de novo o que já tinha gravado, com offsets novos. */
    @Test
    void repeticaoDaCapturaComOutroOffsetNaoMudaNada() throws Exception {
        Cenario c = new Cenario();
        c.fecharRetrato("2026-03-10");
        c.enviar(c.contrato("r", 500L, "1000.00", "ativo"));
        c.enviar(c.parcela("r", 500L, 10, "2026-03-01", "vencida"));
        c.marca(600L);
        var antiga = c.contrato("u", c.proximo(), "900.00", "ativo");
        var paga = c.parcela("u", c.proximo(), 10, "2026-03-01", "paga_atraso");
        var nova = c.contrato("u", c.proximo(), "800.00", "ativo");
        for (var e : java.util.List.of(antiga, paga, nova)) {
            c.enviar(e.copia());
        }
        c.marca(c.proximo());
        int n = c.posicoes().size();
        int transicoes = c.dominio("credito.contrato.faixa_atraso.v1").size();
        long offset = 1_000;
        for (var e : java.util.List.of(antiga, paga, nova)) {
            var repetido = e.copia();
            repetido.origemOffset = offset++;
            c.enviar(repetido);
        }
        c.marca(c.proximo());
        assertEquals(n, c.posicoes().size());
        assertEquals(new BigDecimal("800.00"), c.ultima().saldoDevedor);
        assertEquals(transicoes, c.dominio("credito.contrato.faixa_atraso.v1").size());
    }

    @Test
    void repeticaoDoMesmoEventoNaoMudaNada() throws Exception {
        Cenario c = new Cenario();
        c.fecharRetrato("2026-03-01");
        c.enviar(c.contrato("r", 500L, "1000.00", "ativo"));
        c.marca(600L);
        long t = c.proximo();
        var pag = c.contrato("u", t, "900.00", "ativo");
        c.enviar(pag);
        c.enviar(pag.copia());
        c.marca(t);
        int n = c.posicoes().size();
        c.enviar(pag.copia());
        c.marca(t + 5_000L);
        assertEquals(n, c.posicoes().size());
        assertTrue(c.dominio("credito.contrato.faixa_atraso.v1").isEmpty());
    }
}
