package br.creditpulse.flink.comum;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Produtos fixos: {@code produto_id → modalidade}, do recurso produtos.csv gerado a partir da
 * migração V004 por {@code python -m flink.contratos produtos}.
 */
public final class Produtos {

    public static final String RECURSO = "/produtos.csv";

    private Produtos() {}

    public static Map<Integer, String> carregar() {
        try (InputStream in = Produtos.class.getResourceAsStream(RECURSO)) {
            if (in == null) {
                throw new IllegalStateException("recurso ausente: " + RECURSO);
            }
            Map<Integer, String> mapa = new LinkedHashMap<>();
            BufferedReader leitor = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
            String linha = leitor.readLine(); // cabeçalho
            while ((linha = leitor.readLine()) != null) {
                if (linha.isBlank()) {
                    continue;
                }
                String[] partes = linha.split(",");
                mapa.put(Integer.parseInt(partes[0].trim()), partes[1].trim());
            }
            return Map.copyOf(mapa);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public static String modalidade(Map<Integer, String> produtos, int produtoId) {
        String m = produtos.get(produtoId);
        if (m == null) {
            throw new IllegalArgumentException("produto desconhecido: " + produtoId);
        }
        return m;
    }

    /** {@code VALUES (1, 'consignado'), (2, 'pessoal'), ...} para os scripts SQL. */
    public static String comoValues(Map<Integer, String> produtos) {
        StringBuilder sb = new StringBuilder("VALUES ");
        boolean primeiro = true;
        for (Map.Entry<Integer, String> e : new java.util.TreeMap<>(produtos).entrySet()) {
            if (!primeiro) {
                sb.append(", ");
            }
            sb.append("(CAST(").append(e.getKey()).append(" AS INT), '").append(e.getValue()).append("')");
            primeiro = false;
        }
        return sb.toString();
    }
}
