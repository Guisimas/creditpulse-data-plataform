package br.creditpulse.flink.comum;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Entrega os eventos de várias tabelas a {@link #aplicar} na ordem em que o banco os gravou, e não na
 * ordem em que chegaram. Espera o watermark e aplica de uma vez tudo o que ele liberou.
 *
 * <p>O que sai aqui passa antes do watermark que o liberou. Um operador adiante que também espera esse
 * watermark não atrasa nada.
 */
public abstract class EmOrdem<S> extends KeyedProcessFunction<Integer, Evento, S> {

    private static final long serialVersionUID = 1L;

    private transient ListState<Evento> espera;
    private transient ValueState<Long> proximo;

    @Override
    public void open(OpenContext contexto) throws Exception {
        espera = getRuntimeContext().getListState(new ListStateDescriptor<>("espera", Evento.class));
        proximo = getRuntimeContext().getState(new ValueStateDescriptor<>("proximo", Types.LONG));
    }

    /** Desempate entre eventos da mesma transação e do retrato, que tem um instante só. */
    protected abstract Comparator<Evento> desempate();

    protected abstract void aplicar(Evento e, Collector<S> saida) throws Exception;

    @Override
    public void processElement(Evento e, Context ctx, Collector<S> saida) throws Exception {
        espera.add(e);
        Long agendado = proximo.value();
        if (agendado == null || e.commitEm < agendado) {
            agendar(e.commitEm, ctx);
        }
    }

    private void agendar(long instante, Context ctx) throws Exception {
        ctx.timerService().registerEventTimeTimer(instante);
        proximo.update(instante);
    }

    @Override
    public void onTimer(long instante, OnTimerContext ctx, Collector<S> saida) throws Exception {
        Long agendado = proximo.value();
        if (agendado == null || instante < agendado) {
            return; // o que este temporizador esperava já saiu num disparo anterior
        }
        long watermark = ctx.timerService().currentWatermark();
        List<Evento> prontos = new ArrayList<>();
        List<Evento> restantes = new ArrayList<>();
        long menor = Long.MAX_VALUE;
        for (Evento e : espera.get()) {
            if (e.commitEm <= watermark) {
                prontos.add(e);
            } else {
                restantes.add(e);
                menor = Math.min(menor, e.commitEm);
            }
        }
        espera.update(restantes);
        if (restantes.isEmpty()) {
            proximo.clear();
        } else {
            agendar(menor, ctx);
        }
        prontos.sort(Comparator.comparingLong((Evento e) -> e.commitEm).thenComparing(desempate()));
        for (Evento e : prontos) {
            aplicar(e, saida);
        }
    }
}
