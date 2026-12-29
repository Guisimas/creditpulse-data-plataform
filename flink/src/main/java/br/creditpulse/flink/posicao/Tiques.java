package br.creditpulse.flink.posicao;

import br.creditpulse.flink.comum.EmOrdem;
import br.creditpulse.flink.comum.Evento;
import java.util.Comparator;
import java.util.Map;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.util.Collector;

/**
 * Recálculo diário: a cada fechamento ao vivo, um "tique" para cada contrato ativo naquele
 * instante, com o {@code commit_em} do fechamento. O tique é aplicado depois do grupo do fechamento,
 * quando o watermark passa; assim os dias de atraso envelhecem mesmo sem evento do contrato. As
 * linhas do retrato do calendário não geram tique.
 *
 * <p>Contratos e fechamentos entram na ordem do banco ({@link EmOrdem}): na releitura de um acúmulo, o
 * calendário chega bem antes dos contratos, e o tique sairia para a lista errada.
 *
 * <p>Cada fechamento gera tiques uma vez. O validador entrega "pelo menos uma vez", e o tique de um dia
 * antigo, repetido, levaria a posição de volta a esse dia. Só aqui dá para saber que ele é repetido:
 * no contrato, um tique repetido e um que apenas chegou atrasado são iguais.
 */
public class Tiques extends EmOrdem<Evento> {

    private static final long serialVersionUID = 1L;
    public static final String TABELA = "tique";

    /** Contrato → {lsn da última versão, se está ativo}. */
    private transient MapState<Long, Tuple2<Long, Boolean>> contratos;
    /** O {@code commit_em} do último fechamento que gerou tiques. */
    private transient ValueState<Long> ultimoFechamento;

    @Override
    public void open(OpenContext contexto) throws Exception {
        super.open(contexto);
        contratos = getRuntimeContext().getMapState(new MapStateDescriptor<>("contratos", Types.LONG,
                Types.TUPLE(Types.LONG, Types.BOOLEAN)));
        ultimoFechamento = getRuntimeContext().getState(
                new ValueStateDescriptor<>("ultimo-fechamento", Types.LONG));
    }

    @Override
    protected Comparator<Evento> desempate() {
        return Comparator.comparing((Evento e) -> !"contrato".equals(e.tabela))
                .thenComparingLong(e -> e.lsn);
    }

    @Override
    protected void aplicar(Evento e, Collector<Evento> saida) throws Exception {
        if ("contrato".equals(e.tabela)) {
            long id = e.longo("contrato_id");
            Tuple2<Long, Boolean> visto = contratos.get(id);
            // O validador entrega "pelo menos uma vez": uma versão repetida não reabre o contrato.
            if (visto == null || e.lsn >= visto.f0) {
                contratos.put(id, Tuple2.of(e.lsn, !"d".equals(e.op) && "ativo".equals(e.col("status"))));
            }
            return;
        }
        if ("calendario_operacional".equals(e.tabela) && "c".equals(e.op)) {
            Long ultimo = ultimoFechamento.value();
            if (ultimo != null && e.commitEm <= ultimo) {
                return;
            }
            ultimoFechamento.update(e.commitEm);
            for (Map.Entry<Long, Tuple2<Long, Boolean>> c : contratos.entries()) {
                if (c.getValue().f1) {
                    saida.collect(tique(c.getKey(), e));
                }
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
