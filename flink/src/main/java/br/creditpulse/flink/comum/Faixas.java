package br.creditpulse.flink.comum;

import java.util.List;
import java.util.Map;

/**
 * Faixas de atraso e a conversão para os símbolos Avro do contrato
 * credito.contrato.faixa_atraso.v1 (o Avro não aceita símbolo começando com dígito; ADR 011).
 */
public final class Faixas {

    public static final String EM_DIA = "em_dia";
    public static final String F1_30 = "1_30";
    public static final String F31_60 = "31_60";
    public static final String F61_90 = "61_90";
    public static final String MAIS_90 = "mais_90";

    public static final List<String> ROTULOS = List.of(EM_DIA, F1_30, F31_60, F61_90, MAIS_90);

    private static final Map<String, String> PARA_SIMBOLO = Map.of(
            EM_DIA, "em_dia", F1_30, "atraso_1_30", F31_60, "atraso_31_60",
            F61_90, "atraso_61_90", MAIS_90, "mais_90");
    private static final Map<String, String> PARA_ROTULO = Map.of(
            "em_dia", EM_DIA, "atraso_1_30", F1_30, "atraso_31_60", F31_60,
            "atraso_61_90", F61_90, "mais_90", MAIS_90);

    private Faixas() {}

    /** Em dia (0), 1–30, 31–60, 61–90 e mais de 90 dias. */
    public static String faixaDe(int dias) {
        if (dias <= 0) {
            return EM_DIA;
        }
        if (dias <= 30) {
            return F1_30;
        }
        if (dias <= 60) {
            return F31_60;
        }
        if (dias <= 90) {
            return F61_90;
        }
        return MAIS_90;
    }

    public static String simbolo(String rotulo) {
        String s = PARA_SIMBOLO.get(rotulo);
        if (s == null) {
            throw new IllegalArgumentException("faixa desconhecida: " + rotulo);
        }
        return s;
    }

    /** Símbolo Avro (ou rótulo) → rótulo da faixa. */
    public static String rotulo(String simboloOuRotulo) {
        String r = PARA_ROTULO.get(simboloOuRotulo);
        if (r != null) {
            return r;
        }
        if (ROTULOS.contains(simboloOuRotulo)) {
            return simboloOuRotulo;
        }
        throw new IllegalArgumentException("faixa desconhecida: " + simboloOuRotulo);
    }
}
