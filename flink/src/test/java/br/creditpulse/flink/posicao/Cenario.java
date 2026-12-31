package br.creditpulse.flink.posicao;

import br.creditpulse.flink.comum.Evento;
import br.creditpulse.flink.comum.EventoDominio;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedBroadcastOperatorTestHarness;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;

/**
 * Monta cenários para o {@link EstadoContrato}: um contrato (cliente 42, UF SP, produto 2 =
 * pessoal), parcelas e fechamentos com relógio só de tempo de evento (nunca o relógio real). Os
 * tiques vêm do próprio {@link Tiques}, como no job.
 */
final class Cenario {

    static final Map<String, BigDecimal> PERCENTUAIS = Map.of("em_dia", new BigDecimal("0.0050"),
            "1_30", new BigDecimal("0.0300"), "31_60", new BigDecimal("0.1000"),
            "61_90", new BigDecimal("0.3000"), "mais_90", new BigDecimal("1.0000"));

    final KeyedBroadcastOperatorTestHarness<Long, Evento, Referencia, Posicao> h;
    private final KeyedOneInputStreamOperatorTestHarness<Integer, Evento, Evento> tiques;
    private int tiquesEntregues = 0;
    private long tempo = 1_000L;
    private long offset = 0L;
    private final Map<String, BigDecimal> percentuais = new HashMap<>(PERCENTUAIS);

    Cenario() throws Exception {
        h = ProcessFunctionTestHarnesses.forKeyedBroadcastProcessFunction(
                new EstadoContrato(() -> new HashMap<>(PERCENTUAIS), "mais_90"),
                e -> e.longo("contrato_id"), Types.LONG, EstadoContrato.FECHAMENTOS,
                EstadoContrato.PERCENTUAIS);
        h.open();
        tiques = ProcessFunctionTestHarnesses.forKeyedProcessFunction(new Tiques(), e -> 0, Types.INT);
    }

    static long dia(String iso) {
        return LocalDate.parse(iso).toEpochDay();
    }

    long proximo() {
        tempo += 1_000L;
        return tempo;
    }

    private Evento evento(String tabela, String op, long commit, Map<String, String> colunas) {
        Evento e = new Evento();
        e.tabela = tabela;
        e.op = op;
        e.commitEm = commit;
        e.lsn = ++offset;
        e.origemTopico = "cdc.core." + tabela;
        e.origemOffset = offset;
        e.colunas.putAll(colunas);
        return e;
    }

    Evento contrato(String op, long commit, String saldo, String status) {
        return evento("contrato", op, commit, Map.of("contrato_id", "1", "cliente_id", "42",
                "produto_id", "2", "data_contratacao", "2026-01-10", "saldo_devedor", saldo,
                "status", status, "uf", "SP"));
    }

    Evento parcela(String op, long commit, long id, String vencimento, String status) {
        return evento("parcela", op, commit, Map.of("parcela_id", String.valueOf(id), "contrato_id", "1",
                "data_vencimento", vencimento, "valor_parcela", "100.00",
                "valor_pago", status.startsWith("paga") ? "100.00" : "0.00", "status", status));
    }

    void enviar(Evento e) throws Exception {
        h.processElement(new StreamRecord<>(e, e.commitEm));
        if ("contrato".equals(e.tabela)) {
            tiques.processElement(new StreamRecord<>(e.copia(), e.commitEm));
        }
    }

    /** Fechamento ao vivo do dia {@code iso} no instante {@code commit}, com o tique do contrato. */
    void fechar(String iso, long commit, boolean comTique) throws Exception {
        Referencia r = new Referencia(dia(iso), commit, false);
        percentuais.forEach((k, v) -> r.percentuais.put(k, v.toPlainString()));
        h.processBroadcastElement(r, commit);
        if (comTique) {
            Evento cal = evento("calendario_operacional", "c", commit, Map.of("data_referencia", iso));
            tiques.processElement(new StreamRecord<>(cal, commit));
        }
    }

    /**
     * O tique antes da referência: os dois vêm por caminhos diferentes, e o da referência lê a
     * provisão no banco. Devolve a referência, para o teste entregar depois.
     */
    Referencia fecharSoComTique(String iso, long commit) throws Exception {
        Evento cal = evento("calendario_operacional", "c", commit, Map.of("data_referencia", iso));
        tiques.processElement(new StreamRecord<>(cal, commit));
        Referencia r = new Referencia(dia(iso), commit, false);
        percentuais.forEach((k, v) -> r.percentuais.put(k, v.toPlainString()));
        return r;
    }

    void entregar(Referencia r) throws Exception {
        h.processBroadcastElement(r, r.commitEm);
    }

    void fecharRetrato(String iso) throws Exception {
        h.processBroadcastElement(new Referencia(dia(iso), 0L, true), 0L);
    }

    void percentual(String faixa, String valor) {
        percentuais.put(faixa, new BigDecimal(valor));
    }

    void marca(long t) throws Exception {
        tiques.processWatermark(new Watermark(t));
        List<Evento> gerados = new ArrayList<>(tiques.extractOutputValues());
        for (Evento tique : gerados.subList(tiquesEntregues, gerados.size())) {
            h.processElement(new StreamRecord<>(tique, tique.commitEm));
        }
        tiquesEntregues = gerados.size();
        h.processWatermark(new Watermark(t));
        h.processBroadcastWatermark(new Watermark(t));
    }

    List<Posicao> posicoes() {
        return new ArrayList<>(h.extractOutputValues());
    }

    List<Posicao> internas() {
        var lado = h.getSideOutput(EstadoContrato.INTERNO);
        return lado == null ? List.of()
                : lado.stream().map(StreamRecord::getValue).collect(Collectors.toList());
    }

    Posicao ultima() {
        List<Posicao> p = posicoes();
        return p.get(p.size() - 1);
    }

    List<EventoDominio> dominio(String topico) {
        var lado = h.getSideOutput(EstadoContrato.DOMINIO);
        if (lado == null) {
            return List.of();
        }
        return lado.stream().map(StreamRecord::getValue).filter(d -> d.topico.equals(topico))
                .collect(Collectors.toList());
    }
}
