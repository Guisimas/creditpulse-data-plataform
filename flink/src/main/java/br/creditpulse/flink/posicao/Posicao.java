package br.creditpulse.flink.posicao;

import java.io.Serializable;
import java.math.BigDecimal;

/** A posição calculada de um contrato. */
public class Posicao implements Serializable {

    private static final long serialVersionUID = 1L;

    public long contratoId;
    public long clienteId;
    public String modalidade;
    public String uf;
    public String safra;
    public BigDecimal saldoDevedor;
    public int diasAtraso;
    /** Rótulo da faixa. */
    public String faixaAtraso;
    public BigDecimal provisaoEstimada;
    public String status;
    /** Dias desde a época. */
    public long dataReferencia;
    public long lsn;
    public BigDecimal qtdParcelasAbertasValor;
    public long commitEm;

    public Posicao() {}

    @Override
    public String toString() {
        return "Posicao{" + contratoId + " " + status + " saldo=" + saldoDevedor + " dias=" + diasAtraso
                + " faixa=" + faixaAtraso + " prov=" + provisaoEstimada + " ref=" + dataReferencia + "}";
    }
}
