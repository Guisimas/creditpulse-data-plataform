package br.creditpulse.flink.comum;

import br.creditpulse.flink.comum.SerdesAvro.ClienteRegistro;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.util.Collector;

/**
 * Bytes de {@code valido.core.*} → {@link Evento}. Esses tópicos só recebem o que o validador
 * serializou com o contrato; uma falha aqui é defeito do pipeline e derruba o job (o reinício
 * mostra a causa), em vez de sumir com o dado.
 */
public class DecodificarValido extends RichFlatMapFunction<Bruto, Evento> {

    private static final long serialVersionUID = 1L;

    private final ClienteRegistro registro;
    private transient SerdesAvro.Decodificador decodificador;

    public DecodificarValido(ClienteRegistro registro) {
        this.registro = registro;
    }

    @Override
    public void open(OpenContext contexto) {
        decodificador = new SerdesAvro.Decodificador(registro.criar());
    }

    @Override
    public void flatMap(Bruto b, Collector<Evento> saida) throws Exception {
        if (b.valor == null) {
            return;
        }
        GenericRecord r = (GenericRecord) decodificador.decodificar(b.valor).valor();
        Evento e = ConversorValido.deValido(r);
        e.cabecalhos.putAll(b.cabecalhos);
        saida.collect(e);
    }
}
