package br.creditpulse.flink.validador;

import br.creditpulse.flink.comum.Evento;
import br.creditpulse.flink.comum.MensagemKafka;
import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * DQ-04, DQ-05 e DQ-06: operador keyed pela chave de referência
 * ({@code cliente:<id>}, {@code contrato:<id>}, {@code parcela:<id>}).
 *
 * <p>Cada evento chega aqui como um ou dois {@link Pedido}s: o registro da própria chave (com o
 * atributo que as outras regras usam: {@code data_contratacao} do contrato, {@code valor_parcela}
 * da parcela) e a checagem da chave que ele referencia. A checagem com a referência conhecida
 * avalia DQ-04/DQ-05 e emite o evento; sem ela, o evento espera e vai para a DLQ como DQ-06 se o
 * prazo vencer.
 *
 * <p>O prazo é {@code commit_em + dq.espera_referencia_min} em tempo de evento (watermark), não em
 * relógio real. Com relógio real, um backlog maior que o prazo (o retrato de ~800 mil eventos, ou a
 * volta depois de uma parada) mandava para a DLQ eventos válidos cuja referência só estava atrás na
 * fila. Pelo watermark, o prazo não corre enquanto a fila anda; com a fila vazia, o
 * {@code AvancoOcioso} faz o watermark andar com o relógio e o prazo volta a valer como antes.
 */
public class Referencias extends KeyedProcessFunction<String, Referencias.Pedido, Evento> {

    public static final OutputTag<MensagemKafka> DLQ = new OutputTag<>("dlq-referencias") {};
    /** Marca do atributo de uma chave conhecida sem atributo (cliente). */
    private static final String CONHECIDA = "";

    /** Registro ou checagem de uma chave de referência. */
    public static class Pedido implements Serializable {
        private static final long serialVersionUID = 1L;
        public String chave;
        public boolean registro;
        public String atributo;
        public Evento evento;

        public Pedido() {}

        static Pedido registro(String chave, String atributo) {
            Pedido p = new Pedido();
            p.chave = chave;
            p.registro = true;
            p.atributo = atributo == null ? CONHECIDA : atributo;
            return p;
        }

        static Pedido checagem(String chave, Evento e) {
            Pedido p = new Pedido();
            p.chave = chave;
            p.evento = e;
            return p;
        }
    }

    /** Evento à espera da referência, com o prazo em tempo de processamento. */
    public static class Espera implements Serializable {
        private static final long serialVersionUID = 1L;
        public Evento evento;
        public long prazo;

        public Espera() {}

        Espera(Evento evento, long prazo) {
            this.evento = evento;
            this.prazo = prazo;
        }
    }

    private final long esperaMs;
    private final Clock relogio;
    private transient ValueState<String> atributo;
    private transient ListState<Espera> esperando;
    private transient Reprovacao reprovacao;

    public Referencias(Duration espera) {
        this(espera, Clock.systemUTC());
    }

    public Referencias(Duration espera, Clock relogio) {
        this.esperaMs = espera.toMillis();
        this.relogio = relogio;
    }

    /**
     * Os pedidos de um evento. Remoções, calendário e eventos sem referência viram uma checagem
     * livre (chave própria, sempre aprovada) para sair pelo mesmo operador.
     */
    public static List<Pedido> pedidos(Evento e) {
        List<Pedido> lista = new ArrayList<>(2);
        boolean remocao = "d".equals(e.op);
        if (!remocao) {
            switch (e.tabela) {
                case "cliente" -> lista.add(Pedido.registro("cliente:" + e.col("cliente_id"), null));
                case "contrato" -> lista.add(Pedido.registro("contrato:" + e.col("contrato_id"),
                        e.col("data_contratacao")));
                case "parcela" -> lista.add(Pedido.registro("parcela:" + e.col("parcela_id"),
                        e.col("valor_parcela")));
                default -> { }
            }
        }
        String referida = remocao ? null : switch (e.tabela) {
            case "proposta", "contrato" -> "cliente:" + e.col("cliente_id");
            case "parcela" -> "contrato:" + e.col("contrato_id");
            case "pagamento" -> "parcela:" + e.col("parcela_id");
            default -> null;
        };
        lista.add(Pedido.checagem(referida == null ? "livre:" + e.chaveNegocio() : referida, e));
        return lista;
    }

    @Override
    public void open(OpenContext contexto) {
        atributo = getRuntimeContext().getState(new ValueStateDescriptor<>("atributo", Types.STRING));
        esperando = getRuntimeContext().getListState(
                new ListStateDescriptor<>("esperando", Espera.class));
        reprovacao = new Reprovacao(relogio, getRuntimeContext().getMetricGroup());
    }

    @Override
    public void processElement(Pedido p, Context ctx, Collector<Evento> saida) throws Exception {
        if (p.chave.startsWith("livre:")) {
            saida.collect(p.evento);
            return;
        }
        if (p.registro) {
            atributo.update(p.atributo);
            List<Espera> pendentes = new ArrayList<>();
            esperando.get().forEach(pendentes::add);
            esperando.clear();
            for (Espera w : pendentes) {
                decidir(w.evento, p.atributo, ctx, saida);
            }
            return;
        }
        String conhecido = atributo.value();
        if (conhecido != null) {
            decidir(p.evento, conhecido, ctx, saida);
            return;
        }
        long prazo = p.evento.commitEm + esperaMs;
        esperando.add(new Espera(p.evento, prazo));
        ctx.timerService().registerEventTimeTimer(prazo);
    }

    @Override
    public void onTimer(long instante, OnTimerContext ctx, Collector<Evento> saida) throws Exception {
        List<Espera> ficam = new ArrayList<>();
        for (Espera w : esperando.get()) {
            if (w.prazo <= instante) {
                String tipo = ctx.getCurrentKey().substring(0, ctx.getCurrentKey().indexOf(':'));
                ctx.output(DLQ, reprovacao.dlq(w.evento, "DQ-06", w.evento.tabela + " sem " + tipo
                        + " de referência após " + Duration.ofMillis(esperaMs).toMinutes() + " min"));
            } else {
                ficam.add(w);
            }
        }
        esperando.update(ficam);
    }

    private void decidir(Evento e, String referencia, Context ctx, Collector<Evento> saida) {
        String[] falha = avaliar(e, referencia);
        if (falha == null) {
            saida.collect(e);
        } else {
            ctx.output(DLQ, reprovacao.dlq(e, falha[0], falha[1]));
        }
    }

    /** DQ-04 e DQ-05, com o atributo da referência; {@code null} se aprovado. */
    static String[] avaliar(Evento e, String referencia) {
        if ("parcela".equals(e.tabela) && referencia != null && !referencia.isEmpty()) {
            String vencimento = e.col("data_vencimento");
            if (vencimento != null && LocalDate.parse(vencimento).isBefore(LocalDate.parse(referencia))) {
                return new String[] {"DQ-04", "parcela.data_vencimento anterior à data_contratacao"};
            }
        }
        if ("pagamento".equals(e.tabela) && referencia != null && !referencia.isEmpty()) {
            String valor = e.col("valor");
            if (valor != null && new BigDecimal(valor).compareTo(new BigDecimal(referencia)) > 0) {
                return new String[] {"DQ-05", "pagamento.valor maior que parcela.valor_parcela"};
            }
        }
        return null;
    }
}
