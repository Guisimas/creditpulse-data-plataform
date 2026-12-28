package br.creditpulse.flink.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import br.creditpulse.flink.comum.Evento;
import br.creditpulse.flink.comum.Ids;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;

/**
 * Originação sintética de 120 dias (90 de retrato, 30 ao vivo) em três segmentos:
 * SP/pessoal (20 por dia), BA/pessoal (5 por dia) e RJ/consignado (10 por dia).
 */
class ConcentracaoSqlTest {

    private static final LocalDate INICIO = LocalDate.of(2026, 1, 1);
    private static final int DIAS_RETRATO = 90;
    private static final int DIAS = 120;
    private final List<Evento> eventos = new ArrayList<>();
    private long proximo = 1;

    /** Multiplicador da BA/pessoal entre os dias {@code de} e {@code ate} (contados de INICIO). */
    private void originar(int baPorDia, double multiplicador, int de, int ate) {
        for (int d = 0; d < DIAS; d++) {
            String op = d < DIAS_RETRATO ? "r" : "c";
            LocalDate dia = INICIO.plusDays(d);
            int ba = d >= de && d <= ate ? (int) Math.round(baPorDia * multiplicador) : baPorDia;
            adicionar(1, 2, 20, dia, op);
            adicionar(2, 2, ba, dia, op);
            adicionar(3, 1, 10, dia, op);
        }
    }

    private void adicionar(long cliente, int produto, int n, LocalDate dia, String op) {
        for (int i = 0; i < n; i++) {
            Evento e = evento("contrato", op, dia);
            e.colunas.putAll(Map.of("contrato_id", String.valueOf(proximo++), "cliente_id",
                    String.valueOf(cliente), "produto_id", String.valueOf(produto),
                    "valor_principal", "1000.00", "data_contratacao", dia.toString()));
            eventos.add(e);
        }
    }

    /** O retrato tem um instante só; ao vivo, cada dia simulado tem o seu. */
    private static Evento evento(String tabela, String op, LocalDate dia) {
        Evento e = new Evento();
        e.tabela = tabela;
        e.op = op;
        e.commitEm = "r".equals(op) ? 1_000L : 1_000L * dia.toEpochDay();
        return e;
    }

    private List<Row> alertas() throws Exception {
        for (String[] c : new String[][] {{"1", "SP"}, {"2", "BA"}, {"3", "RJ"}}) {
            Evento e = evento("cliente", "r", INICIO);
            e.colunas.putAll(Map.of("cliente_id", c[0], "uf", c[1]));
            eventos.add(e);
        }
        // Tudo embaralhado, como na leitura de um acúmulo em vários tópicos e partições, e com
        // repetições, que o validador pode entregar.
        eventos.addAll(new ArrayList<>(eventos.subList(0, 500)));
        Collections.shuffle(eventos, new Random(7));
        SqlTeste s = new SqlTeste();
        Originacao.registrar(s.t, s.env.fromData(eventos).assignTimestampsAndWatermarks(
                WatermarkStrategy.<Evento>noWatermarks().withTimestampAssigner(
                        (e, t) -> e.commitEm)),
                "concentracao");
        s.visoes("concentracao", Map.of());
        assertTrue(s.mudancas("alertas_invalidos").isEmpty());
        return s.mudancas("alertas_validos");
    }

    @Test
    void segmentoTriplicadoPorDuasSemanasAoVivoGeraUmUnicoAlertaSoParaEle() throws Exception {
        originar(5, 3.0, 100, 113);
        List<Row> a = alertas();
        assertEquals(1, a.size(), a.toString());
        Row r = a.get(0);
        assertEquals("segmento", r.getField("entidade_tipo"));
        assertEquals("BA/pessoal", r.getField("entidade_id"));
        assertEquals("concentracao-v1", r.getField("versao_regra"));
        Map<?, ?> m = (Map<?, ?>) r.getField("metricas");
        assertTrue(m.containsKey("participacao_recente") && m.containsKey("participacao_habitual"));
        String primeiroFim = ((java.time.LocalDateTime) r.getField("janela_inicio")).plusDays(7)
                .toString() + ":00";
        assertEquals(Ids.alertaId("CONCENTRACAO", "segmento:BA/pessoal", primeiroFim), r.getField("alerta_id"));
        assertEquals("ATENCAO", r.getField("severidade"));
    }

    @Test
    void razaoAcimaDeTresEhCritica() throws Exception {
        originar(5, 6.0, 100, 113);
        List<Row> a = alertas();
        assertEquals(1, a.size());
        assertEquals("CRITICO", a.get(0).getField("severidade"));
    }

    @Test
    void razaoAbaixoDoLimiteNaoAlerta() throws Exception {
        originar(5, 1.5, 100, 113);
        assertTrue(alertas().isEmpty());
    }

    @Test
    void menosDeTrintaContratosRecentesNaoAlerta() throws Exception {
        originar(1, 3.0, 100, 113);
        assertTrue(alertas().isEmpty());
    }

    @Test
    void concentracaoNoRetratoNaoAlerta() throws Exception {
        originar(5, 3.0, 60, 73);
        assertTrue(alertas().isEmpty());
    }
}
