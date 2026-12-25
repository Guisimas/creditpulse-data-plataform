package br.creditpulse.flink.posicao;

import br.creditpulse.flink.comum.Evento;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Recálculo diário: a cada fechamento ao vivo, um "tique" para cada contrato ativo,
 * com o {@code commit_em} do fechamento. O tique entra no buffer do contrato e é aplicado depois do
 * grupo do fechamento, quando o watermark passa; assim os dias de atraso envelhecem mesmo sem
 * evento do contrato. As linhas do retrato do calendário não geram tique.
 */
public class Tiques extends KeyedProcessFunction<Integer, Evento, Evento> {

    private static final long serialVersionUID = 1L;
    public static final String TABELA = "tique";

    private transient MapState<Long, Boolean> ativos;

    @Override
    public void open(OpenContext contexto) {
        ativos = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("contratos-ativos", Types.LONG, Types.BOOLEAN));
    }

    @Override
    public void processElement(Evento e, Context ctx, Collector<Evento> saida) throws Exception {
        if ("contrato".equals(e.tabela)) {
            long id = e.longo("contrato_id");
            if (!"d".equals(e.op) && "ativo".equals(e.col("status"))) {
                ativos.put(id, true);
            } else {
                ativos.remove(id);
            }
            return;
        }
        if ("calendario_operacional".equals(e.tabela) && "c".equals(e.op)) {
            for (Long id : ativos.keys()) {
                saida.collect(tique(id, e));
            }
        }
    }

    public static Evento tique(long contratoId, Evento fechamento) {
        Evento t = new Evento();
        t.tabela = TABELA;
        t.op = "t";
        t.commitEm = fechamento.commitEm;
        t.lsn = Long.MAX_VALUE;
        t.diaSimulado = fechamento.diaSimulado;
        t.origemTopico = TABELA;
        t.origemOffset = fechamento.commitEm;
        t.colunas.put("contrato_id", String.valueOf(contratoId));
        return t;
    }
}
