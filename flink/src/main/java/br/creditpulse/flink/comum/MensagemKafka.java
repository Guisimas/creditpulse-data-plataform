package br.creditpulse.flink.comum;

import java.io.Serializable;
import java.util.LinkedHashMap;

/** Uma mensagem já serializada, com tópico, chave, valor e cabeçalhos (sinks Kafka dos jobs Java). */
public class MensagemKafka implements Serializable {

    private static final long serialVersionUID = 1L;

    public String topico;
    public byte[] chave;
    public byte[] valor;
    public LinkedHashMap<String, String> cabecalhos = new LinkedHashMap<>();

    public MensagemKafka() {}

    public MensagemKafka(String topico, byte[] chave, byte[] valor) {
        this.topico = topico;
        this.chave = chave;
        this.valor = valor;
    }

    public MensagemKafka cabecalho(String nome, String valor) {
        cabecalhos.put(nome, valor);
        return this;
    }

    @Override
    public String toString() {
        return "MensagemKafka{" + topico + " " + cabecalhos + "}";
    }
}
