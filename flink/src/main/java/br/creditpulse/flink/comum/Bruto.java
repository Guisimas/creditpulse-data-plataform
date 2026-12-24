package br.creditpulse.flink.comum;

import java.io.Serializable;
import java.util.HashMap;

/** Uma mensagem Kafka em bytes, com a posição de origem (entrada do validador). */
public class Bruto implements Serializable {

    private static final long serialVersionUID = 1L;

    public String topico;
    public int particao;
    public long offset;
    public long timestamp;
    public byte[] chave;
    public byte[] valor;
    /** Só os cabeçalhos {@code creditpulse.*} (injeção e reprocessamento). */
    public HashMap<String, String> cabecalhos = new HashMap<>();

    public Bruto() {}

    public Bruto(String topico, int particao, long offset, byte[] chave, byte[] valor) {
        this.topico = topico;
        this.particao = particao;
        this.offset = offset;
        this.chave = chave;
        this.valor = valor;
    }
}
