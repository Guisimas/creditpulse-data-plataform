package br.creditpulse.flink.posicao;

import br.creditpulse.flink.comum.Ambiente;
import br.creditpulse.flink.comum.Bruto;
import br.creditpulse.flink.comum.DecodificarValido;
import br.creditpulse.flink.comum.Evento;
import br.creditpulse.flink.comum.EventoDominio;
import br.creditpulse.flink.comum.LeituraOrdenada;
import br.creditpulse.flink.comum.LimitesDosTopicos;
import br.creditpulse.flink.comum.MensagemKafka;
import br.creditpulse.flink.comum.Regras;
import br.creditpulse.flink.comum.SaidaDominio;
import br.creditpulse.flink.comum.SerdesAvro.ClienteRegistro;
import br.creditpulse.flink.comum.SinksKafka;
import br.creditpulse.flink.comum.Tabelas;
import java.time.Duration;
import java.time.LocalDate;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Job {@code posicao}: posição por contrato no serving e em
 * {@code interno.posicao_contrato}, transições de faixa e alertas FAIXA_ATRASO.
 */
public final class JobPosicao {

    public static final String NOME = "posicao";
    public static final List<String> TOPICOS = List.of("contrato", "parcela", "cliente",
            "calendario_operacional");
    /**
     * Paralelismo do {@code estado do contrato} e das saídas dele (ADR 012, decisão 13). Ao vivo,
     * cada fechamento gera um tique por contrato ativo (30 a 40 mil por dia simulado de 60 s); com
     * paralelismo 1 o recálculo levava de 80 a 117 s e o atraso crescia sem limite. A chave é o
     * contrato, então a ordem por contrato não muda. Fonte, enriquecimento e tiques ficam em 1.
     */
    static final int PARALELISMO_ESTADO = 3;

    private JobPosicao() {}

    public static void main(String[] args) throws Exception {
        Regras regras = Regras.carregar();
        StreamExecutionEnvironment env = Ambiente.criar(NOME);
        ClienteRegistro registro = ClienteRegistro.url(Ambiente.registro());
        List<String> topicos = TOPICOS.stream().map(Tabelas::topicoValido).toList();
        long atraso = Duration.ofSeconds(regras.inteiro("watermark.atraso_s")).toMillis();
        DataStream<Evento> eventos = env.fromSource(SinksKafka.fonteBytes(NOME, topicos),
                        WatermarkStrategy.noWatermarks(), "valido.core.*").uid("fonte")
                .transform("leitura ordenada", TypeInformation.of(Evento.class),
                        new LeituraOrdenada(new DecodificarValido(registro), atraso,
                                LimitesDosTopicos.kafka(NOME, topicos)))
                .uid("leitura");
        Saida s = montar(eventos, regras, FonteProvisao.jdbc());

        int p = PARALELISMO_ESTADO;
        s.posicoes.addSink(Saidas.serving()).name("serving.posicao_contrato").uid("sink-serving")
                .setParallelism(p);
        s.posicoes.getSideOutput(EstadoContrato.INTERNO)
                .map(new Saidas.ParaInterno(registro)).name("serializar interno").uid("interno")
                .setParallelism(p)
                .sinkTo(SinksKafka.sink(NOME + "-interno", DeliveryGuarantee.AT_LEAST_ONCE))
                .name(Saidas.TOPICO_INTERNO).uid("sink-interno").setParallelism(p);
        SingleOutputStreamOperator<MensagemKafka> dominio = s.dominio
                .process(new SaidaDominio(registro)).name("serializar credito.*").uid("dominio")
                .setParallelism(p);
        dominio.sinkTo(SinksKafka.sink(NOME, DeliveryGuarantee.EXACTLY_ONCE))
                .name("credito.*").uid("sink-dominio").setParallelism(p);
        dominio.getSideOutput(SaidaDominio.DLQ)
                .sinkTo(SinksKafka.sink(NOME + "-dlq", DeliveryGuarantee.AT_LEAST_ONCE))
                .name("dlq.dominio").uid("sink-dlq").setParallelism(p);
        env.execute(NOME);
    }

    /** As saídas da topologia, separadas dos sinks para os testes. */
    public record Saida(SingleOutputStreamOperator<Posicao> posicoes, DataStream<EventoDominio> dominio) {}

    /** {@code comTempo} já traz o {@code commit_em} como tempo de evento e o watermark. */
    public static Saida montar(DataStream<Evento> comTempo, Regras regras, FonteProvisao provisao) {
        DataStream<Evento> contratos = comTempo.filter(e -> "contrato".equals(e.tabela)).name("contratos");
        DataStream<Evento> clientes = comTempo.filter(e -> "cliente".equals(e.tabela)).name("clientes");
        DataStream<Evento> parcelas = comTempo.filter(e -> "parcela".equals(e.tabela)).name("parcelas");
        DataStream<Evento> calendario = comTempo
                .filter(e -> "calendario_operacional".equals(e.tabela)).name("calendario");

        DataStream<Evento> enriquecidos = contratos.keyBy(e -> e.longo("cliente_id"))
                .connect(clientes.keyBy(e -> e.longo("cliente_id")))
                .process(new EnriquecerCliente()).name("uf do cliente").uid("cliente");
        DataStream<Evento> tiques = contratos.union(calendario).keyBy(e -> 0)
                .process(new Tiques()).name("tiques do fechamento").uid("tiques");
        BroadcastStream<Referencia> referencias = calendario
                .filter(e -> !"d".equals(e.op))
                .map(new LerProvisao(provisao)).name("referências").uid("referencias")
                .broadcast(EstadoContrato.FECHAMENTOS, EstadoContrato.PERCENTUAIS);

        SingleOutputStreamOperator<Posicao> posicoes = enriquecidos.union(parcelas, tiques)
                .keyBy(e -> e.longo("contrato_id"))
                .connect(referencias)
                .process(new EstadoContrato(provisao, regras.texto("faixa.alerta_a_partir_de")))
                .name("estado do contrato").uid("estado").setParallelism(PARALELISMO_ESTADO);
        return new Saida(posicoes, posicoes.getSideOutput(EstadoContrato.DOMINIO));
    }

    /** Fechamento → referência; num fechamento ao vivo, relê os percentuais de provisão. */
    static final class LerProvisao extends RichMapFunction<Evento, Referencia> {
        private static final long serialVersionUID = 1L;
        private final FonteProvisao fonte;

        LerProvisao(FonteProvisao fonte) {
            this.fonte = fonte;
        }

        @Override
        public void open(OpenContext contexto) {}

        @Override
        public Referencia map(Evento e) {
            boolean retrato = "r".equals(e.op);
            Referencia r = new Referencia(LocalDate.parse(e.col("data_referencia")).toEpochDay(),
                    e.commitEm, retrato);
            if (!retrato) {
                Map<String, java.math.BigDecimal> lidos = fonte.ler();
                HashMap<String, String> texto = new HashMap<>();
                lidos.forEach((k, v) -> texto.put(k, v.toPlainString()));
                r.percentuais = texto;
            }
            return r;
        }
    }
}
