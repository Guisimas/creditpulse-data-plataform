package br.creditpulse.flink.posicao;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.flink.api.common.functions.DefaultOpenContext;
import org.apache.flink.streaming.util.MockStreamingRuntimeContext;
import org.junit.jupiter.api.Test;

/** ADR 012, decisão 17: o lote do serving vira um único comando, sem contrato repetido. */
class SinkServingTest {

    /** Guarda os lotes; falha nas primeiras {@code falhas} gravações. */
    static final class Falso implements SinkServing.Gravador {
        final List<List<Posicao>> lotes = new CopyOnWriteArrayList<>();
        int falhas;
        int tentativas;
        boolean fechado;

        @Override
        public void abrir() {}

        @Override
        public void gravar(List<Posicao> lote) throws SQLException {
            tentativas++;
            if (falhas > 0) {
                falhas--;
                throw new SQLException("conexão caiu");
            }
            lotes.add(new ArrayList<>(lote));
        }

        @Override
        public void fechar() {
            fechado = true;
        }
    }

    static Posicao posicao(long contrato, long lsn, long dia) {
        Posicao p = new Posicao();
        p.contratoId = contrato;
        p.clienteId = 7;
        p.modalidade = "pessoal";
        p.uf = "SP";
        p.safra = "2026-01";
        p.saldoDevedor = new BigDecimal("1000.00");
        p.diasAtraso = 3;
        p.faixaAtraso = "1_30";
        p.provisaoEstimada = new BigDecimal("30.00");
        p.status = "ativo";
        p.dataReferencia = dia;
        p.lsn = lsn;
        return p;
    }

    static SinkServing abrir(Falso g, int tamanho, long intervaloMs) throws Exception {
        SinkServing s = new SinkServing(g, tamanho, intervaloMs, 2, 1);
        s.setRuntimeContext(new MockStreamingRuntimeContext(true, 1, 0));
        s.open(DefaultOpenContext.INSTANCE);
        return s;
    }

    @Test
    void loteGuardaSoAUltimaPosicaoDeCadaContrato() throws Exception {
        Falso g = new Falso();
        SinkServing s = abrir(g, 3, 0);
        s.invoke(posicao(1, 10, 100), null);
        s.invoke(posicao(2, 11, 100), null);
        s.invoke(posicao(1, 12, 101), null); // mesmo contrato: substitui, o lote segue com 2
        assertEquals(0, g.lotes.size());
        s.invoke(posicao(3, 13, 100), null); // terceiro contrato: grava
        assertEquals(1, g.lotes.size());
        List<Posicao> lote = g.lotes.get(0);
        assertEquals(3, lote.size());
        Posicao um = lote.stream().filter(p -> p.contratoId == 1).findFirst().orElseThrow();
        assertEquals(12, um.lsn);
        assertEquals(101, um.dataReferencia);
        assertEquals(0, s.pendentes());
    }

    @Test
    void checkpointGravaOLoteIncompleto() throws Exception {
        Falso g = new Falso();
        SinkServing s = abrir(g, 500, 0);
        s.invoke(posicao(1, 1, 100), null);
        s.snapshotState(null);
        assertEquals(1, g.lotes.size());
        s.snapshotState(null); // lote vazio: nada a gravar
        assertEquals(1, g.lotes.size());
    }

    @Test
    void loteSaiPeloTempoSemNovasPosicoes() throws Exception {
        Falso g = new Falso();
        SinkServing s = abrir(g, 500, 20);
        s.invoke(posicao(1, 1, 100), null);
        long limite = System.currentTimeMillis() + 5_000;
        while (g.lotes.isEmpty() && System.currentTimeMillis() < limite) {
            Thread.sleep(10);
        }
        assertEquals(1, g.lotes.size());
        s.close();
    }

    @Test
    void repeteAteDarCertoEFalhaDepoisDasTentativas() throws Exception {
        Falso g = new Falso();
        g.falhas = 2; // 2 tentativas extras: a terceira grava
        SinkServing s = abrir(g, 1, 0);
        s.invoke(posicao(1, 1, 100), null);
        assertEquals(3, g.tentativas);
        assertEquals(1, g.lotes.size());

        Falso ruim = new Falso();
        ruim.falhas = 10;
        SinkServing r = abrir(ruim, 1, 0);
        assertThrows(SQLException.class, () -> r.invoke(posicao(1, 1, 100), null));
        assertEquals(3, ruim.tentativas);
    }

    @Test
    void falhaNoLotePorTempoApareceNaProximaPosicao() throws Exception {
        Falso g = new Falso();
        g.falhas = 100;
        SinkServing s = abrir(g, 500, 10);
        s.invoke(posicao(1, 1, 100), null);
        long limite = System.currentTimeMillis() + 5_000;
        while (g.tentativas < 3 && System.currentTimeMillis() < limite) {
            Thread.sleep(10);
        }
        Thread.sleep(50);
        assertThrows(RuntimeException.class, () -> s.invoke(posicao(2, 2, 100), null));
    }

    @Test
    void closeGravaOQueSobrouEFechaAConexao() throws Exception {
        Falso g = new Falso();
        SinkServing s = abrir(g, 500, 0);
        s.invoke(posicao(1, 1, 100), null);
        s.close();
        assertEquals(1, g.lotes.size());
        assertTrue(g.fechado);
    }

    @Test
    void comandoTemUmaLinhaDeParametrosPorPosicao() {
        String sql = GravadorServing.comando(2);
        assertTrue(sql.startsWith("INSERT INTO serving.posicao_contrato (contrato_id, cliente_id, "));
        assertEquals(24, sql.chars().filter(c -> c == '?').count());
        assertTrue(sql.contains("?), (?"));
        assertTrue(sql.contains("ON CONFLICT (contrato_id) DO UPDATE SET"));
        assertTrue(sql.endsWith("lsn = EXCLUDED.lsn"));
        assertTrue(!sql.contains("atualizado_em"), "atualizado_em é do banco");
    }

    @Test
    void parametrosDaSegundaLinhaComecamNoTreze() throws Exception {
        Map<Integer, Object> valores = new TreeMap<>();
        PreparedStatement ps = (PreparedStatement) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] {PreparedStatement.class}, (proxy, metodo, args) -> {
                    if (metodo.getName().startsWith("set")) {
                        valores.put((Integer) args[0], args[1]);
                    }
                    return null;
                });
        long dia = LocalDate.parse("2026-03-02").toEpochDay();
        GravadorServing.preencher(ps, 0, posicao(1, 10, dia));
        GravadorServing.preencher(ps, 1, posicao(2, 20, dia));
        assertEquals(24, valores.size());
        assertEquals(2L, valores.get(13));
        assertEquals(new BigDecimal("1000.00"), valores.get(18));
        assertEquals(Date.valueOf("2026-03-02"), valores.get(23));
        assertEquals(20L, valores.get(24));
        assertEquals("ativo", valores.get(22));
    }
}
