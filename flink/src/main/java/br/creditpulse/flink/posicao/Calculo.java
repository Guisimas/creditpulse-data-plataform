package br.creditpulse.flink.posicao;

import br.creditpulse.flink.comum.Faixas;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Collection;
import java.util.Map;

/** As fórmulas de docs/metricas.md, sem estado e sem relógio. */
public final class Calculo {

    private Calculo() {}

    /** {@code data_referencia − min(vencimento das vencidas)}, com piso 0; 0 sem vencida. */
    public static int diasAtraso(long dataReferencia, Collection<Parcela> parcelas) {
        long menor = Long.MAX_VALUE;
        for (Parcela p : parcelas) {
            if (p.vencida() && p.vencimento < menor) {
                menor = p.vencimento;
            }
        }
        if (menor == Long.MAX_VALUE) {
            return 0;
        }
        return (int) Math.max(0, dataReferencia - menor);
    }

    /** {@code saldo × percentual da faixa}, escala 2, HALF_EVEN. */
    public static BigDecimal provisao(BigDecimal saldo, String faixa, Map<String, BigDecimal> percentuais) {
        BigDecimal percentual = percentuais.get(faixa);
        if (percentual == null) {
            throw new IllegalStateException("sem percentual de provisão para a faixa " + faixa);
        }
        return saldo.multiply(percentual).setScale(2, RoundingMode.HALF_EVEN);
    }

    public static BigDecimal abertasValor(Collection<Parcela> parcelas) {
        BigDecimal total = BigDecimal.ZERO.setScale(2);
        for (Parcela p : parcelas) {
            if (p.emAberto()) {
                total = total.add(p.valorParcela);
            }
        }
        return total;
    }

    public static String faixa(int dias) {
        return Faixas.faixaDe(dias);
    }
}
