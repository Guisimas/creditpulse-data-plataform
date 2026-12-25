package br.creditpulse.flink.posicao;

import br.creditpulse.flink.comum.Evento;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Junta a UF do cliente a cada evento de contrato (keyed por {@code cliente_id}). Um
 * contrato que chega antes do cliente espera aqui.
 */
public class EnriquecerCliente extends KeyedCoProcessFunction<Long, Evento, Evento, Evento> {

    private static final long serialVersionUID = 1L;
    public static final String UF = "uf";

    private transient ValueState<String> uf;
    private transient ListState<Evento> pendentes;

    @Override
    public void open(OpenContext contexto) {
        uf = getRuntimeContext().getState(new ValueStateDescriptor<>("uf", String.class));
        pendentes = getRuntimeContext().getListState(
                new ListStateDescriptor<>("contratos-sem-cliente", Evento.class));
    }

    @Override
    public void processElement1(Evento contrato, Context ctx, Collector<Evento> saida) throws Exception {
        String conhecida = uf.value();
        if (conhecida == null) {
            pendentes.add(contrato);
            return;
        }
        contrato.colunas.put(UF, conhecida);
        saida.collect(contrato);
    }

    @Override
    public void processElement2(Evento cliente, Context ctx, Collector<Evento> saida) throws Exception {
        if ("d".equals(cliente.op) || cliente.col(UF) == null) {
            return;
        }
        uf.update(cliente.col(UF));
        for (Evento contrato : pendentes.get()) {
            contrato.colunas.put(UF, cliente.col(UF));
            saida.collect(contrato);
        }
        pendentes.clear();
    }
}
