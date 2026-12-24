package br.creditpulse.flink.validador;

import br.creditpulse.flink.comum.Evento;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Dia simulado de cada evento. Os fechamentos chegam em broadcast; cada evento espera o
 * watermark (atraso de 2 s sobre o {@code commit_em}) antes de receber o dia, o que resolve a corrida
 * com a linha do calendário. Regra: o menor dia fechado ao vivo com {@code commit_em(D) ≥ t}; sem
 * nenhum, o último dia fechado + 1 (o dia aberto). As linhas do retrato ({@code op = r}) recebem o dia
 * aberto, e os dias fechados lidos no retrato só contam como "último dia fechado".
 *
 * <p>O operador é particionado por balde ({@link #balde}: o hash da chave de negócio em
 * {@link #BALDES} grupos), não pela chave: a mesma chave cai sempre no mesmo balde, então a ordem
 * por chave se mantém, e cada balde tem um único temporizador ativo, no menor {@code commit_em}
 * pendente. Por chave, o retrato registrava ~800 mil temporizadores e listas que disparavam de uma
 * vez quando o watermark passava, e o disparo em bloco travava os checkpoints (ADR 012, decisão 12).
 *
 * <p>Cada balde solta de uma vez tudo o que o watermark liberou, então não há ordem entre baldes. As
 * propostas são a exceção: o {@code velocity} e o {@code carteira} abrem janelas sobre o
 * {@code criado_em} simulado, em que 1 s real são 24 min. Elas vão para um balde por partição de
 * origem, e cada partição sai na ordem do commit (ADR 012, decisão 15).
 */
public class DiaSimulado extends KeyedBroadcastProcessFunction<Integer, Evento, Fechamento, Evento> {

    private static final long serialVersionUID = 1L;
    /** Grupos do particionamento: bem mais que o paralelismo, para equilibrar as subtarefas. */
    public static final int BALDES = 64;
    public static final MapStateDescriptor<Long, Long> FECHAMENTOS =
            new MapStateDescriptor<>("fechamentos", Types.LONG, Types.LONG);
    private static final ZoneId SAO_PAULO = ZoneId.of("America/Sao_Paulo");

    private transient ListState<Evento> pendentes;
    private transient ValueState<Long> proximo;

    /**
     * O balde de um evento: estável por chave de negócio. Nas propostas é o da partição de origem, que
     * também é estável por chave (a captura particiona pela chave primária).
     */
    public static int balde(Evento e) {
        if ("proposta".equals(e.tabela)) {
            return Math.floorMod(("proposta@" + e.origemParticao).hashCode(), BALDES);
        }
        return Math.floorMod(e.chaveNegocio().hashCode(), BALDES);
    }

    @Override
    public void open(OpenContext contexto) {
        pendentes = getRuntimeContext().getListState(
                new ListStateDescriptor<>("pendentes", Evento.class));
        proximo = getRuntimeContext().getState(new ValueStateDescriptor<>("proximo", Types.LONG));
    }

    @Override
    public void processElement(Evento e, ReadOnlyContext ctx, Collector<Evento> saida) throws Exception {
        pendentes.add(e);
        Long agendado = proximo.value();
        if (agendado == null || e.commitEm < agendado) {
            if (agendado != null) {
                ctx.timerService().deleteEventTimeTimer(agendado);
            }
            ctx.timerService().registerEventTimeTimer(e.commitEm);
            proximo.update(e.commitEm);
        }
    }

    @Override
    public void processBroadcastElement(Fechamento f, Context ctx, Collector<Evento> saida)
            throws Exception {
        BroadcastState<Long, Long> estado = ctx.getBroadcastState(FECHAMENTOS);
        // O retrato não traz o instante real do fechamento (o ts_ms é o da leitura): guarda -1 e
        // o dia só conta como "último dia fechado". Um fechamento ao vivo guarda o commit_em.
        Long atual = estado.get(f.dia);
        if (atual == null || (atual < 0 && !f.retrato)) {
            estado.put(f.dia, f.retrato ? -1L : f.commitEm);
        }
    }

    @Override
    public void onTimer(long instante, OnTimerContext ctx, Collector<Evento> saida) throws Exception {
        long watermark = ctx.timerService().currentWatermark();
        List<Evento> prontos = new ArrayList<>();
        List<Evento> restantes = new ArrayList<>();
        for (Evento e : pendentes.get()) {
            (e.commitEm <= watermark ? prontos : restantes).add(e);
        }
        if (!prontos.isEmpty()) {
            prontos.sort(Comparator.comparingLong((Evento e) -> e.commitEm)
                    .thenComparingLong(e -> e.lsn));
            // Os fechamentos são lidos uma vez por disparo, não por evento.
            List<Map.Entry<Long, Long>> fechamentos = new ArrayList<>();
            ctx.getBroadcastState(FECHAMENTOS).immutableEntries().forEach(fechamentos::add);
            for (Evento e : prontos) {
                e.diaSimulado = (int) dia(fechamentos, e);
                saida.collect(e);
            }
            pendentes.update(restantes);
        }
        // Um único temporizador ativo por balde: o do menor commit_em que ainda espera.
        long menor = restantes.stream().mapToLong(e -> e.commitEm).min().orElse(Long.MAX_VALUE);
        if (menor == Long.MAX_VALUE) {
            proximo.clear();
        } else {
            Long agendado = proximo.value();
            if (agendado == null || agendado <= watermark || menor < agendado) {
                ctx.timerService().registerEventTimeTimer(menor);
                proximo.update(menor);
            }
        }
    }

    /** O dia simulado de um evento, dados os fechamentos conhecidos ({@code dia → commit_em}). */
    static long dia(Iterable<Map.Entry<Long, Long>> fechamentos, Evento e) {
        Long ultimo = null;
        Long menorQueFechaDepois = null;
        for (Map.Entry<Long, Long> f : fechamentos) {
            long d = f.getKey();
            if (ultimo == null || d > ultimo) {
                ultimo = d;
            }
            if (!"r".equals(e.op) && f.getValue() >= 0 && f.getValue() >= e.commitEm
                    && (menorQueFechaDepois == null || d < menorQueFechaDepois)) {
                menorQueFechaDepois = d;
            }
        }
        if (menorQueFechaDepois != null) {
            return menorQueFechaDepois;
        }
        if (ultimo != null) {
            return ultimo + 1;
        }
        // Sem calendário (banco sem histórico): a data civil do commit em São Paulo.
        return LocalDate.ofInstant(Instant.ofEpochMilli(e.commitEm), SAO_PAULO).toEpochDay();
    }
}
