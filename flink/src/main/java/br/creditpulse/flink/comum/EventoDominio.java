package br.creditpulse.flink.comum;

import java.io.Serializable;
import java.util.LinkedHashMap;

/** Um evento de domínio ainda não serializado: tópico, chave, campos e a origem (para a DLQ). */
public class EventoDominio implements Serializable {

    private static final long serialVersionUID = 1L;

    public String topico;
    /** {@code evento_id} ou {@code alerta_id}. */
    public String id;
    /** Valor da chave Avro do tópico (long do contrato ou texto do alerta_id). */
    public Object chave;
    public LinkedHashMap<String, Object> campos = new LinkedHashMap<>();
    public String origemTopico = Dlq.NAO_SE_APLICA;
    public String origemParticao = Dlq.NAO_SE_APLICA;
    public String origemOffset = Dlq.NAO_SE_APLICA;

    public EventoDominio() {}

    public EventoDominio(String topico, String id, Object chave) {
        this.topico = topico;
        this.id = id;
        this.chave = chave;
    }

    public EventoDominio campo(String nome, Object valor) {
        campos.put(nome, valor);
        return this;
    }

    @Override
    public String toString() {
        return "EventoDominio{" + topico + " " + id + " " + campos + "}";
    }
}
