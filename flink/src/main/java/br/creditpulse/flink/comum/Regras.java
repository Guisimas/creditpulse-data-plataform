package br.creditpulse.flink.comum;

import java.io.IOException;
import java.io.InputStream;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;
import org.tomlj.Toml;
import org.tomlj.TomlParseResult;
import org.tomlj.TomlTable;

/**
 * Parâmetros das regras ({@code flink/config/regras.toml}). Na imagem o
 * arquivo fica em /opt/flink/creditpulse/config/; sem ele (testes), vale a cópia empacotada no jar.
 */
public final class Regras implements Serializable {

    private static final long serialVersionUID = 1L;
    public static final String CAMINHO_IMAGEM = "/opt/flink/creditpulse/config/regras.toml";
    public static final String RECURSO = "/config/regras.toml";

    private final Map<String, String> valores;

    public Regras(Map<String, String> valores) {
        this.valores = Map.copyOf(valores);
    }

    public static Regras carregar() {
        String caminho = System.getenv().getOrDefault("CREDITPULSE_REGRAS", CAMINHO_IMAGEM);
        Path arquivo = Path.of(caminho);
        try {
            if (Files.exists(arquivo)) {
                return de(Toml.parse(arquivo));
            }
            try (InputStream in = Regras.class.getResourceAsStream(RECURSO)) {
                if (in == null) {
                    throw new IllegalStateException("regras.toml ausente em " + caminho + " e no jar");
                }
                return de(Toml.parse(in));
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public static Regras deTexto(String toml) {
        return de(Toml.parse(toml));
    }

    private static Regras de(TomlParseResult toml) {
        if (toml.hasErrors()) {
            throw new IllegalArgumentException("regras.toml inválido: " + toml.errors().get(0));
        }
        Map<String, String> planos = new TreeMap<>();
        for (String secao : toml.keySet()) {
            TomlTable tabela = toml.getTable(secao);
            if (tabela == null) {
                continue;
            }
            for (String chave : tabela.keySet()) {
                planos.put(secao + "." + chave, String.valueOf(tabela.get(chave)));
            }
        }
        return new Regras(planos);
    }

    /** As chaves {@code secao.chave} → valor em texto, para as variáveis dos scripts SQL. */
    public Map<String, String> variaveis() {
        return valores;
    }

    public String texto(String chave) {
        String v = valores.get(chave);
        if (v == null) {
            throw new IllegalArgumentException("chave ausente em regras.toml: " + chave);
        }
        return v;
    }

    public long inteiro(String chave) {
        return Long.parseLong(texto(chave));
    }

    public boolean logico(String chave) {
        return Boolean.parseBoolean(texto(chave));
    }
}
