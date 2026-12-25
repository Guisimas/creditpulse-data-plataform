package br.creditpulse.flink.validador;

import br.creditpulse.flink.comum.Ambiente;
import br.creditpulse.flink.comum.Bruto;
import br.creditpulse.flink.comum.Evento;
import br.creditpulse.flink.comum.MensagemKafka;
import br.creditpulse.flink.comum.Regras;
import br.creditpulse.flink.comum.SerdesAvro.ClienteRegistro;
import br.creditpulse.flink.comum.SinksKafka;
import br.creditpulse.flink.comum.Tabelas;
import java.time.Duration;
import java.time.LocalDate;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Job {@code validador}: lê {@code cdc.core.*} em bytes, decodifica (DQ-01),
 * atribui o dia simulado, aplica as regras de qualidade e grava {@code valido.core.<tabela>}; os
 * reprovados vão para a {@code dlq.cdc} com os bytes originais e os cabeçalhos.
 */
public final class JobValidador {

    static final int PARALELISMO = 3;

    public static final String NOME = "validador";

    private JobValidador() {}

    public static void main(String[] args) throws Exception {
        Regras regras = Regras.carregar();
        StreamExecutionEnvironment env = Ambiente.criar(NOME);
        // O validador recebe todo o retrato (~800 mil eventos) e o dia simulado é por chave:
        // paralelismo 3 para o retrato caber em minutos (ADR 012, decisão 12).
        env.setParallelism(PARALELISMO);
        DataStream<Bruto> brutos = env.fromSource(
                SinksKafka.fonteBytes(NOME, Tabelas.TODAS.stream().map(Tabelas::topicoCdc).toList()),
                WatermarkStrategy.noWatermarks(), "cdc.core.*");
        montar(brutos, ClienteRegistro.url(Ambiente.registro()), regras)
                .sinkTo(SinksKafka.sink(NOME, DeliveryGuarantee.AT_LEAST_ONCE))
                .name("valido.core.* e dlq.cdc");
        env.execute(NOME);
    }

    /** A topologia, separada da fonte e do sink para os testes. */
    public static DataStream<MensagemKafka> montar(
            DataStream<Bruto> brutos, ClienteRegistro registro, Regras regras) {
        Duration atraso = Duration.ofSeconds(regras.inteiro("watermark.atraso_s"));
        SingleOutputStreamOperator<Evento> decodificados = brutos
                .process(new Decodificacao(registro)).name("decodificar (DQ-01)").uid("decodificar");
        DataStream<Evento> comTempo = decodificados
                .assignTimestampsAndWatermarks(Ambiente.watermark(atraso, (e, t) -> e.commitEm))
                .name("watermark commit_em").uid("watermark");

        BroadcastStream<Fechamento> fechamentos = comTempo
                .filter(e -> "calendario_operacional".equals(e.tabela) && !"d".equals(e.op))
                .map(e -> new Fechamento(LocalDate.parse(e.col("data_referencia")).toEpochDay(),
                        e.commitEm, "r".equals(e.op)))
                .name("fechamentos").uid("fechamentos")
                .broadcast(DiaSimulado.FECHAMENTOS);

        DataStream<Evento> comDia = comTempo
                .keyBy(DiaSimulado::balde)
                .connect(fechamentos)
                .process(new DiaSimulado()).name("dia simulado").uid("dia-simulado");

        // DQ-02 e DQ-03 sem estado; DQ-04 a DQ-06 keyed pela chave de referência.
        SingleOutputStreamOperator<Evento> semEstado = comDia
                .process(new RegrasDq()).name("regras DQ-02/03").uid("regras-dq");
        Duration espera = Duration.ofMinutes(regras.inteiro("dq.espera_referencia_min"));
        SingleOutputStreamOperator<Evento> referenciados = semEstado
                .flatMap((Evento e, org.apache.flink.util.Collector<Referencias.Pedido> c) ->
                        Referencias.pedidos(e).forEach(c::collect))
                .returns(Referencias.Pedido.class).name("pedidos de referência").uid("pedidos")
                .keyBy(p -> p.chave)
                .process(new Referencias(espera)).name("referências DQ-04/05/06").uid("referencias");

        DataStream<MensagemKafka> aprovados = referenciados
                .process(new Serializacao(registro)).name("serializar valido.core.*").uid("serializar");

        return aprovados.union(
                decodificados.getSideOutput(Decodificacao.DLQ),
                semEstado.getSideOutput(RegrasDq.DLQ),
                referenciados.getSideOutput(Referencias.DLQ));
    }
}
