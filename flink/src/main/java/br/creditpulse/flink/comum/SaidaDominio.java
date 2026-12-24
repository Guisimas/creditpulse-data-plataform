package br.creditpulse.flink.comum;

import br.creditpulse.flink.comum.SerdesAvro.ClienteRegistro;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import java.time.Clock;
import java.util.Map;
import org.apache.avro.Schema;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * Serializa eventos de domínio antes do sink: o que passa no contrato vai para o tópico
 * {@code credito.*}; o que não passa sai pela saída lateral para a {@code dlq.dominio}, em JSON, sem
 * derrubar o job.
 */
public class SaidaDominio extends ProcessFunction<EventoDominio, MensagemKafka> {

    private static final long serialVersionUID = 1L;
    public static final OutputTag<MensagemKafka> DLQ = new OutputTag<>("dlq-dominio") {};
    public static final String ALERTA = "credito.alerta.v1";
    public static final String FAIXA = "credito.contrato.faixa_atraso.v1";

    private final ClienteRegistro registro;
    private final Clock relogio;
    private transient Map<String, SerdesAvro.Codificador> valores;
    private transient Map<String, SerdesAvro.Codificador> chaves;
    private transient Counter alertas;
    private transient Counter transicoes;

    public SaidaDominio(ClienteRegistro registro) {
        this(registro, Clock.systemUTC());
    }

    public SaidaDominio(ClienteRegistro registro, Clock relogio) {
        this.registro = registro;
        this.relogio = relogio;
    }

    @Override
    public void open(OpenContext contexto) {
        SchemaRegistryClient cliente = registro.criar();
        valores = Map.of(
                ALERTA, new SerdesAvro.Codificador(cliente, ALERTA + "-value",
                        SerdesAvro.contrato("dominio", ALERTA + "-value")),
                FAIXA, new SerdesAvro.Codificador(cliente, FAIXA + "-value",
                        SerdesAvro.contrato("dominio", FAIXA + "-value")));
        chaves = Map.of(
                ALERTA, new SerdesAvro.Codificador(cliente, ALERTA + "-key",
                        SerdesAvro.contrato("dominio", ALERTA + "-key")),
                FAIXA, new SerdesAvro.Codificador(cliente, FAIXA + "-key",
                        SerdesAvro.contrato("dominio", FAIXA + "-key")));
        alertas = getRuntimeContext().getMetricGroup().counter("creditpulse_alertas_total");
        transicoes = getRuntimeContext().getMetricGroup().counter("creditpulse_transicoes_total");
    }

    @Override
    public void processElement(EventoDominio e, Context ctx, Collector<MensagemKafka> saida) {
        SerdesAvro.Codificador valor = valores.get(e.topico);
        SerdesAvro.Codificador chave = chaves.get(e.topico);
        try {
            if (valor == null) {
                throw new IllegalArgumentException("tópico de domínio desconhecido: " + e.topico);
            }
            Schema schema = valor.schema();
            byte[] v = valor.codificar(ConversorDominio.registro(schema, e.campos));
            byte[] k = chave.codificar(e.chave);
            saida.collect(new MensagemKafka(e.topico, k, v));
            (ALERTA.equals(e.topico) ? alertas : transicoes).inc();
        } catch (RuntimeException f) {
            ctx.output(DLQ, Dlq.dominio(e.id, ConversorDominio.json(e.campos), e.origemTopico,
                    e.origemParticao, e.origemOffset, f.getMessage(), Dlq.NAO_SE_APLICA, relogio));
        }
    }
}
