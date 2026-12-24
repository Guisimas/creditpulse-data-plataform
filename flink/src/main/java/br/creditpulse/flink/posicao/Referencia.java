package br.creditpulse.flink.posicao;

import java.io.Serializable;
import java.util.HashMap;

/**
 * Um dia fechado do calendário, levado em broadcast à posição, com os percentuais de provisão lidos
 * no fechamento (só nos fechamentos ao vivo).
 */
public class Referencia implements Serializable {

    private static final long serialVersionUID = 1L;

    public long dia;
    public long commitEm;
    public boolean retrato;
    /** faixa → percentual em texto; vazio no retrato. */
    public HashMap<String, String> percentuais = new HashMap<>();

    public Referencia() {}

    public Referencia(long dia, long commitEm, boolean retrato) {
        this.dia = dia;
        this.commitEm = commitEm;
        this.retrato = retrato;
    }
}
