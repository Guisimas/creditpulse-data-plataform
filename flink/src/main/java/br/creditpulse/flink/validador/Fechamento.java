package br.creditpulse.flink.validador;

import java.io.Serializable;

/** Um dia fechado do calendário operacional e o instante de commit do fechamento. */
public class Fechamento implements Serializable {

    private static final long serialVersionUID = 1L;

    /** {@code data_referencia} em dias desde a época. */
    public long dia;
    public long commitEm;
    /** {@code true} quando veio do retrato ({@code op = r}). */
    public boolean retrato;

    public Fechamento() {}

    public Fechamento(long dia, long commitEm, boolean retrato) {
        this.dia = dia;
        this.commitEm = commitEm;
        this.retrato = retrato;
    }
}
