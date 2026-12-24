package br.creditpulse.flink.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import br.creditpulse.flink.comum.Ids;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.table.api.Schema;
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
    private final List<Row> contratos = new ArrayList<>();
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
            contratos.add(Row.of(proximo++, cliente, produto, new BigDecimal("1000.00"), dia, op));
        }
    }

    private List<Row> alertas() throws Exception {
        SqlTeste s = new SqlTeste();
        var tipo = Types.ROW_NAMED(
                new String[] {"contrato_id", "cliente_id", "produto_id", "valor_principal", "data_contratacao", "op"},
                Types.LONG, Types.LONG, Types.INT, Types.BIG_DEC, Types.LOCAL_DATE, Types.STRING);
        // Como em produção (o validador só emite o contrato depois do cliente dele, DQ-06), os
        // contratos chegam depois dos clientes. Sem isso, as duas fontes finitas disputam a ordem e,
        // se o watermark dos contratos passar antes de a UF chegar, a janela descarta as linhas.
        s.t.createTemporaryView("contrato", s.env.fromData(tipo, contratos.toArray(new Row[0]))
                .map(new DepoisDosClientes()).returns(tipo),
                Schema.newBuilder().column("contrato_id", "BIGINT").column("cliente_id", "BIGINT")
                        .column("produto_id", "INT").column("valor_principal", "DECIMAL(12, 2)")
                        .column("data_contratacao", "DATE").column("op", "STRING")
                        .columnByExpression("pt", "PROCTIME()").build());
        s.t.createTemporaryView("cliente", s.env.fromData(Types.ROW_NAMED(
                new String[] {"cliente_id", "uf", "op"}, Types.LONG, Types.STRING, Types.STRING),
                Row.of(1L, "SP", "r"), Row.of(2L, "BA", "r"), Row.of(3L, "RJ", "r")),
                Schema.newBuilder().columnByExpression("pt", "PROCTIME()").build());
        s.visoes("concentracao", Map.of());
        assertTrue(s.mudancas("alertas_invalidos").isEmpty());
        return s.mudancas("alertas_validos");
    }

    /** Segura o primeiro contrato até os três clientes (fonte finita e minúscula) passarem. */
    private static final class DepoisDosClientes implements MapFunction<Row, Row> {
        private static final long serialVersionUID = 1L;
        private boolean primeiro = true;

        @Override
        public Row map(Row r) throws InterruptedException {
            if (primeiro) {
                primeiro = false;
                Thread.sleep(3_000);
            }
            return r;
        }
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
