package br.creditpulse.flink.comum;

import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.api.dataview.MapView;
import org.apache.flink.table.functions.AggregateFunction;

/**
 * {@code propostas_24h(proposta_id BIGINT, criado_em TIMESTAMP(3)) → INT}: quantas propostas há nas 24 h
 * até a mais recente, com os dois extremos.
 *
 * <p>O resultado depende só do conjunto de propostas, nunca da ordem de chegada, do relógio ou do
 * watermark. Com uma janela de tempo de evento, as últimas propostas ficavam presas quando o fluxo
 * parava, e a releitura dos mesmos eventos podia dar outro número (ADR 014). Uma proposta repetida
 * conta uma vez. O estado guarda só as propostas dessas 24 h.
 */
public class PropostasRecentesFn extends AggregateFunction<Integer, PropostasRecentesFn.Acumulado> {

    private static final long serialVersionUID = 1L;
    static final long JANELA_MS = 24 * 60 * 60 * 1_000L;

    /** Proposta → {@code criado_em}, só das que estão na janela. */
    public static class Acumulado {
        public MapView<Long, Long> propostas = new MapView<>();
        public long maisRecente = Long.MIN_VALUE;
        public int quantidade = 0;
    }

    @Override
    public Acumulado createAccumulator() {
        return new Acumulado();
    }

    public void accumulate(Acumulado a, Long propostaId, @DataTypeHint("TIMESTAMP(3)") LocalDateTime criadoEm)
            throws Exception {
        if (propostaId == null || criadoEm == null) {
            return;
        }
        long instante = criadoEm.toInstant(ZoneOffset.UTC).toEpochMilli();
        if ((a.maisRecente != Long.MIN_VALUE && instante < a.maisRecente - JANELA_MS)
                || a.propostas.contains(propostaId)) {
            return;
        }
        a.propostas.put(propostaId, instante);
        a.quantidade++;
        if (instante > a.maisRecente) {
            a.maisRecente = instante;
            List<Long> vencidas = new ArrayList<>();
            for (Map.Entry<Long, Long> p : a.propostas.entries()) {
                if (p.getValue() < instante - JANELA_MS) {
                    vencidas.add(p.getKey());
                }
            }
            for (Long id : vencidas) {
                a.propostas.remove(id);
                a.quantidade--;
            }
        }
    }

    @Override
    public Integer getValue(Acumulado a) {
        return a.quantidade;
    }
}
