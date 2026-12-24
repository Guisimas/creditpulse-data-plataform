package br.creditpulse.flink.validador;

import br.creditpulse.flink.comum.ConversorValido;
import br.creditpulse.flink.comum.Dlq;
import br.creditpulse.flink.comum.Evento;
import br.creditpulse.flink.comum.MensagemKafka;
import br.creditpulse.flink.comum.SerdesAvro;
import br.creditpulse.flink.comum.SerdesAvro.ClienteRegistro;
import br.creditpulse.flink.comum.Tabelas;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import java.time.Clock;
import java.util.HashMap;
import java.util.Map;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Grava cada evento aprovado em {@code valido.core.<tabela>} com o contrato de contracts/valido/.
 * Um evento que o contrato não aceita vai para a {@code dlq.cdc}.
 */
public class Serializacao extends ProcessFunction<Evento, MensagemKafka> {

    private static final long serialVersionUID = 1L;

    private final ClienteRegistro registro;
    private final Clock relogio;
    private transient Map<String, SerdesAvro.Codificador> valores;
    private transient Map<String, SerdesAvro.Codificador> chaves;

    public Serializacao(ClienteRegistro registro) {
        this(registro, Clock.systemUTC());
    }

    public Serializacao(ClienteRegistro registro, Clock relogio) {
        this.registro = registro;
        this.relogio = relogio;
    }

    @Override
    public void open(OpenContext contexto) {
        SchemaRegistryClient cliente = registro.criar();
        valores = new HashMap<>();
        chaves = new HashMap<>();
        for (String tabela : Tabelas.TODAS) {
            String topico = Tabelas.topicoValido(tabela);
            valores.put(tabela, new SerdesAvro.Codificador(cliente, topico + "-value",
                    SerdesAvro.contrato("valido", topico + "-value")));
            chaves.put(tabela, new SerdesAvro.Codificador(cliente, topico + "-key",
                    SerdesAvro.contrato("valido", topico + "-key")));
        }
    }

    @Override
    public void processElement(Evento e, Context ctx, Collector<MensagemKafka> saida) {
        SerdesAvro.Codificador valor = valores.get(e.tabela);
        SerdesAvro.Codificador chave = chaves.get(e.tabela);
        try {
            byte[] v = valor.codificar(ConversorValido.paraValido(e, valor.schema()));
            byte[] k = chave.codificar(ConversorValido.chaveValida(e, chave.schema()));
            MensagemKafka m = new MensagemKafka(Tabelas.topicoValido(e.tabela), k, v);
            String reprocessado = e.cabecalhos.get("creditpulse.reprocessado");
            if (reprocessado != null) {
                m.cabecalho("creditpulse.reprocessado", reprocessado);
            }
            saida.collect(m);
        } catch (RuntimeException f) {
            MensagemKafka m = Dlq.cdc(e.origemTopico, e.origemParticao, e.origemOffset, e.chaveBruta,
                    e.valorBruto, "DQ-01", "não cabe no contrato validado: "
                            + f.getClass().getSimpleName(), String.valueOf(e.contratoVersao), relogio);
            e.cabecalhos.forEach(m::cabecalho);
            saida.collect(m);
        }
    }
}
