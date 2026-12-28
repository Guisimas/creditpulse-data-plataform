package br.creditpulse.flink.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.junit.jupiter.api.Test;

/** Carteira e features do cliente. */
class CarteiraSqlTest {

    private static final String[] POSICAO = {"contrato_id", "cliente_id", "modalidade", "uf", "safra",
        "saldo_devedor", "dias_atraso", "faixa_atraso", "provisao_estimada", "status", "data_referencia",
        "lsn", "qtd_parcelas_abertas_valor", "commit_em"};
    private static final TypeInformation<Row> TIPO_POSICAO = Types.ROW_NAMED(POSICAO, Types.LONG,
            Types.LONG, Types.STRING, Types.STRING, Types.STRING, Types.BIG_DEC, Types.INT, Types.STRING,
            Types.BIG_DEC, Types.STRING, Types.LOCAL_DATE, Types.LONG, Types.BIG_DEC, Types.LOCAL_DATE_TIME);

    private final List<Row> posicoes = new ArrayList<>();
    private final List<Row> clientes = new ArrayList<>();
    private final List<Row> propostas = new ArrayList<>();
    private long t = 0;

    private void posicao(RowKind tipo, long id, long cliente, String modalidade, String uf, String saldo,
            int dias, String faixa, String provisao, String status, String abertas) {
        Row r = Row.ofKind(tipo, id, cliente, modalidade, uf, "2026-01", new BigDecimal(saldo), dias, faixa,
                new BigDecimal(provisao), status, LocalDate.of(2026, 3, 1), ++t, new BigDecimal(abertas),
                LocalDateTime.of(2026, 3, 1, 12, 0).plusSeconds(t));
        posicoes.add(r);
    }

    private void cliente(long id, String renda) {
        clientes.add(Row.of(id, new BigDecimal(renda), "r", LocalDateTime.of(2026, 1, 1, 0, 0).plusSeconds(id)));
    }

    private void proposta(long id, long cliente, String criadoEm) {
        propostas.add(Row.of(id, cliente, "c", LocalDateTime.parse(criadoEm)));
    }

    private SqlTeste montar() {
        if (clientes.isEmpty()) {
            cliente(-1, "1.00");
        }
        SqlTeste s = new SqlTeste();
        s.t.createTemporaryView("posicao_bruta", s.t.fromChangelogStream(
                s.env.fromData(TIPO_POSICAO, posicoes.toArray(new Row[0])),
                Schema.newBuilder().primaryKey("contrato_id").build(), ChangelogMode.upsert()));
        s.t.executeSql("CREATE TEMPORARY VIEW posicao AS SELECT contrato_id, cliente_id, modalidade, uf, safra, "
                + "CAST(saldo_devedor AS DECIMAL(12, 2)) AS saldo_devedor, dias_atraso, faixa_atraso, "
                + "CAST(provisao_estimada AS DECIMAL(12, 2)) AS provisao_estimada, status, data_referencia, lsn, "
                + "CAST(qtd_parcelas_abertas_valor AS DECIMAL(14, 2)) AS qtd_parcelas_abertas_valor, "
                + "CAST(commit_em AS TIMESTAMP(3)) AS commit_em FROM posicao_bruta");
        s.t.createTemporaryView("cliente_bruto", s.env.fromData(Types.ROW_NAMED(
                new String[] {"cliente_id", "renda_mensal", "op", "commit_bruto"}, Types.LONG, Types.BIG_DEC,
                Types.STRING, Types.LOCAL_DATE_TIME), clientes.toArray(new Row[0])),
                Schema.newBuilder().columnByExpression("commit_em", "CAST(commit_bruto AS TIMESTAMP(3))")
                        .watermark("commit_em", "commit_em - INTERVAL '2' SECOND").build());
        s.t.executeSql("CREATE TEMPORARY VIEW cliente AS SELECT cliente_id, "
                + "CAST(renda_mensal AS DECIMAL(12, 2)) AS renda_mensal, op, commit_em FROM cliente_bruto");
        Row[] p = propostas.isEmpty() ? new Row[] {Row.of(-1L, -1L, "c", LocalDateTime.of(2000, 1, 1, 0, 0))}
                : propostas.toArray(new Row[0]);
        s.t.createTemporaryView("proposta_bruta", s.env.fromData(Types.ROW_NAMED(
                new String[] {"proposta_id", "cliente_id", "op", "criado_bruto"}, Types.LONG, Types.LONG,
                Types.STRING, Types.LOCAL_DATE_TIME), p),
                Schema.newBuilder().columnByExpression("criado_em", "CAST(criado_bruto AS TIMESTAMP(3))")
                        .watermark("criado_em", "criado_em - INTERVAL '60' MINUTE").build());
        s.t.executeSql("CREATE TEMPORARY VIEW proposta AS SELECT proposta_id, cliente_id, op, criado_em "
                + "FROM proposta_bruta");
        s.visoes("carteira", Map.of());
        return s;
    }

    private static BigDecimal dec(Row r, String campo) {
        return (BigDecimal) r.getField(campo);
    }

    @Test
    void soContratosAtivosESomaDasFaixasIgualAoSaldo() throws Exception {
        posicao(RowKind.INSERT, 1, 10, "pessoal", "SP", "1000.00", 0, "em_dia", "5.00", "ativo", "100.00");
        posicao(RowKind.INSERT, 2, 11, "pessoal", "SP", "500.00", 40, "31_60", "50.00", "ativo", "100.00");
        posicao(RowKind.INSERT, 3, 12, "pessoal", "SP", "250.00", 100, "mais_90", "250.00", "ativo", "0.00");
        posicao(RowKind.INSERT, 4, 12, "pessoal", "SP", "0.00", 0, "em_dia", "0.00", "liquidado", "0.00");
        Map<List<Object>, Row> c = montar().estado("carteira_calc", "modalidade", "uf");
        Row sp = c.get(List.of("pessoal", "SP"));
        assertEquals(3, sp.getField("qtd_contratos"));
        assertEquals(new BigDecimal("1750.00"), dec(sp, "saldo_total"));
        assertEquals(dec(sp, "saldo_total"), dec(sp, "saldo_em_dia").add(dec(sp, "saldo_1_30"))
                .add(dec(sp, "saldo_31_60")).add(dec(sp, "saldo_61_90")).add(dec(sp, "saldo_mais_90")));
        assertEquals(new BigDecimal("0.4286"), dec(sp, "over30_pct")); // 750 / 1750
        assertEquals(new BigDecimal("0.1429"), dec(sp, "over90_pct")); // 250 / 1750
        assertEquals(new BigDecimal("305.00"), dec(sp, "provisao_total"));
    }

    @Test
    void saldoZeroDaPercentuaisZero() throws Exception {
        posicao(RowKind.INSERT, 1, 10, "cartao", "BA", "0.00", 0, "em_dia", "0.00", "ativo", "0.00");
        Row ba = montar().estado("carteira_calc", "modalidade", "uf").get(List.of("cartao", "BA"));
        assertEquals(0, dec(ba, "over30_pct").signum());
        assertEquals(0, dec(ba, "over90_pct").signum());
    }

    @Test
    void contratoBaixadoSaiDoAgregadoESegmentoVazioEhApagado() throws Exception {
        posicao(RowKind.INSERT, 1, 10, "pessoal", "SP", "1000.00", 0, "em_dia", "5.00", "ativo", "0.00");
        posicao(RowKind.INSERT, 2, 11, "pessoal", "SP", "300.00", 95, "mais_90", "300.00", "ativo", "0.00");
        posicao(RowKind.INSERT, 3, 12, "consignado", "RJ", "200.00", 0, "em_dia", "1.00", "ativo", "0.00");
        posicao(RowKind.UPDATE_AFTER, 2, 11, "pessoal", "SP", "300.00", 120, "mais_90", "300.00",
                "baixado_prejuizo", "0.00");
        posicao(RowKind.UPDATE_AFTER, 3, 12, "consignado", "RJ", "0.00", 0, "em_dia", "0.00", "liquidado", "0.00");
        Map<List<Object>, Row> c = montar().estado("carteira_calc", "modalidade", "uf");
        Row sp = c.get(List.of("pessoal", "SP"));
        assertEquals(1, sp.getField("qtd_contratos"));
        assertEquals(new BigDecimal("1000.00"), dec(sp, "saldo_total"));
        assertEquals(new BigDecimal("5.00"), dec(sp, "provisao_total"));
        assertFalse(c.containsKey(List.of("consignado", "RJ")));
    }

    @Test
    void propostasDas24hNaoDependemDaOrdemDeChegada() throws Exception {
        String[] horarios = {"2026-03-01T09:29:59", "2026-03-01T09:30:00", "2026-03-01T22:00:00",
            "2026-03-02T09:30:00"}; // a primeira passa das 24 h; a segunda está no limite e conta
        posicao(RowKind.INSERT, 1, 99, "pessoal", "SP", "100.00", 0, "em_dia", "0.50", "ativo", "0.00");
        int[][] ordens = {{0, 1, 2, 3}, {3, 2, 1, 0}, {2, 0, 3, 1}, {1, 3, 0, 2}};
        for (int o = 0; o < ordens.length; o++) {
            cliente(20 + o, "1000.00");
            for (int i : ordens[o]) {
                proposta(100 * (o + 1) + i, 20 + o, horarios[i]);
            }
        }
        Map<List<Object>, Row> f = montar().estado("cliente_features_calc", "cliente_id");
        for (int o = 0; o < ordens.length; o++) {
            assertEquals(3, f.get(List.of(20L + o)).getField("qtd_propostas_24h"), "ordem " + o);
        }
    }

    @Test
    void featuresDoCliente() throws Exception {
        cliente(10, "2000.00");
        cliente(11, "0.00");
        cliente(12, "1000.00");
        posicao(RowKind.INSERT, 1, 10, "pessoal", "SP", "1000.00", 5, "1_30", "30.00", "ativo", "300.00");
        posicao(RowKind.INSERT, 2, 10, "cartao", "SP", "500.00", 40, "31_60", "50.00", "ativo", "200.00");
        posicao(RowKind.INSERT, 3, 10, "cartao", "SP", "0.00", 90, "61_90", "0.00", "liquidado", "0.00");
        posicao(RowKind.INSERT, 4, 11, "pessoal", "SP", "100.00", 0, "em_dia", "0.50", "ativo", "50.00");
        proposta(1, 10, "2026-03-01T10:00:00");
        proposta(2, 10, "2026-03-02T09:00:00");
        proposta(3, 10, "2026-03-02T09:30:00");
        proposta(3, 10, "2026-03-02T09:30:00"); // repetida depois de uma falha: conta uma vez
        proposta(4, 11, "2026-02-01T09:30:00");
        Map<List<Object>, Row> f = montar().estado("cliente_features_calc", "cliente_id");
        Row c10 = f.get(List.of(10L));
        assertEquals(40, c10.getField("dias_atraso_max"));
        assertEquals(new BigDecimal("1500.00"), dec(c10, "saldo_total"));
        assertEquals(3, c10.getField("qtd_propostas_24h")); // 10:00 do dia 1 está a menos de 24 h de 09:30
        assertEquals(new BigDecimal("0.2500"), dec(c10, "comprometimento_renda")); // 500 / 2000
        Row c11 = f.get(List.of(11L));
        assertEquals(0, dec(c11, "comprometimento_renda").signum()); // renda 0
        assertEquals(1, c11.getField("qtd_propostas_24h"));
        Row c12 = f.get(List.of(12L));
        assertEquals(0, c12.getField("dias_atraso_max"));
        assertEquals(0, c12.getField("qtd_propostas_24h"));
        assertEquals(0, dec(c12, "saldo_total").signum());
    }
}
