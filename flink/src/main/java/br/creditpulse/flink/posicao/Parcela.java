package br.creditpulse.flink.posicao;

import java.io.Serializable;
import java.math.BigDecimal;

/** O que a posição guarda de cada parcela. */
public class Parcela implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Vencimento em dias desde a época. */
    public long vencimento;
    public String status;
    public BigDecimal valorParcela;
    public BigDecimal valorPago;
    /** O {@code lsn} da versão guardada: uma versão igual ou mais velha é repetição. */
    public long lsn;

    public Parcela() {}

    public Parcela(long vencimento, String status, BigDecimal valorParcela, BigDecimal valorPago) {
        this.vencimento = vencimento;
        this.status = status;
        this.valorParcela = valorParcela;
        this.valorPago = valorPago;
    }

    public boolean vencida() {
        return "vencida".equals(status);
    }

    public boolean emAberto() {
        return "aberta".equals(status) || "vencida".equals(status);
    }
}
