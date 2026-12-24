package br.creditpulse.flink.comum;

import java.util.List;
import java.util.Map;

/** As seis tabelas capturadas do core, os tópicos e as chaves primárias. */
public final class Tabelas {

    public static final List<String> TODAS = List.of(
            "cliente", "proposta", "contrato", "parcela", "pagamento", "calendario_operacional");

    private static final Map<String, String> PK = Map.of(
            "cliente", "cliente_id",
            "proposta", "proposta_id",
            "contrato", "contrato_id",
            "parcela", "parcela_id",
            "pagamento", "pagamento_id",
            "calendario_operacional", "data_referencia");

    private Tabelas() {}

    public static String pk(String tabela) {
        String pk = PK.get(tabela);
        if (pk == null) {
            throw new IllegalArgumentException("tabela desconhecida: " + tabela);
        }
        return pk;
    }

    public static String topicoCdc(String tabela) {
        return "cdc.core." + tabela;
    }

    public static String topicoValido(String tabela) {
        return "valido.core." + tabela;
    }

    /** {@code cdc.core.parcela} ou {@code valido.core.parcela} → {@code parcela}. */
    public static String deTopico(String topico) {
        int i = topico.lastIndexOf('.');
        String tabela = topico.substring(i + 1);
        pk(tabela);
        return tabela;
    }
}
