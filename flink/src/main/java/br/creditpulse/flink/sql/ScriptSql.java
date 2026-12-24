package br.creditpulse.flink.sql;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Leitura de um script {@code flink/sql/<job>.sql}: substituição das variáveis {@code ${...}} e
 * divisão em comandos. Os valores secretos nunca aparecem em {@link #descrever(String)}.
 */
public final class ScriptSql {

    private static final Pattern VARIAVEL = Pattern.compile("\\$\\{([A-Za-z_][A-Za-z0-9_.]*)}");
    /** Variáveis que nunca vão para log (segredos). */
    public static final Set<String> SECRETAS = Set.of("PG_FLINK_SENHA", "FLINK_SP_CLIENT_SECRET");

    private ScriptSql() {}

    /** Troca cada {@code ${nome}}; uma variável sem valor é erro (o job não sobe pela metade). */
    public static String substituir(String sql, Map<String, String> valores) {
        Matcher m = VARIAVEL.matcher(sql);
        StringBuilder sb = new StringBuilder();
        while (m.find()) {
            String nome = m.group(1);
            String valor = valores.get(nome);
            if (valor == null) {
                throw new IllegalArgumentException("variável sem valor no script: ${" + nome + "}");
            }
            m.appendReplacement(sb, Matcher.quoteReplacement(valor));
        }
        m.appendTail(sb);
        return sb.toString();
    }

    /** Variáveis usadas no script (para validar antes de substituir e para o log). */
    public static List<String> variaveis(String sql) {
        List<String> nomes = new ArrayList<>();
        Matcher m = VARIAVEL.matcher(sql);
        while (m.find()) {
            if (!nomes.contains(m.group(1))) {
                nomes.add(m.group(1));
            }
        }
        return nomes;
    }

    /**
     * Divide em comandos pelo {@code ;} fora de aspas e de comentários {@code --}. Os marcadores
     * {@code BEGIN STATEMENT SET} e {@code END} são descartados: o executor junta todo INSERT num
     * único conjunto de comandos.
     */
    public static List<String> comandos(String sql) {
        List<String> saida = new ArrayList<>();
        StringBuilder atual = new StringBuilder();
        boolean aspas = false;
        for (int i = 0; i < sql.length(); i++) {
            char c = sql.charAt(i);
            if (!aspas && c == '-' && i + 1 < sql.length() && sql.charAt(i + 1) == '-') {
                int fim = sql.indexOf('\n', i);
                i = fim < 0 ? sql.length() : fim;
                atual.append('\n');
                continue;
            }
            if (c == '\'') {
                aspas = !aspas;
            }
            if (c == ';' && !aspas) {
                adicionar(saida, atual.toString());
                atual.setLength(0);
            } else {
                atual.append(c);
            }
        }
        adicionar(saida, atual.toString());
        return saida;
    }

    private static void adicionar(List<String> saida, String comando) {
        String limpo = comando.strip();
        String normal = limpo.toUpperCase(Locale.ROOT).replaceAll("\\s+", " ");
        if (limpo.isEmpty() || normal.equals("BEGIN STATEMENT SET") || normal.equals("END")
                || normal.equals("EXECUTE STATEMENT SET BEGIN")) {
            return;
        }
        if (normal.startsWith("EXECUTE STATEMENT SET BEGIN ")) {
            limpo = limpo.substring(limpo.toUpperCase(Locale.ROOT).indexOf("BEGIN") + 5).strip();
        }
        saida.add(limpo);
    }

    public static boolean ehInsert(String comando) {
        return comando.toUpperCase(Locale.ROOT).startsWith("INSERT ");
    }

    /**
     * Comando próprio do executor (não é SQL do Flink): {@code TEMPO DE EVENTO <nova> SOBRE <visao>
     * (<coluna>, INTERVAL '<n>' <unidade>)} cria {@code <nova>} com o tempo de evento e o watermark
     * declarados de novo sobre uma visão que só recebe inserções (depois de um join regular, que
     * perde o atributo de tempo). Ver {@link ExecutorSql#tempoDeEvento}.
     */
    static final java.util.regex.Pattern TEMPO_DE_EVENTO = java.util.regex.Pattern.compile(
            "(?is)^TEMPO\\s+DE\\s+EVENTO\\s+(\\w+)\\s+SOBRE\\s+(\\w+)\\s*\\(\\s*(\\w+)\\s*,\\s*(INTERVAL\\s+'[^']+'\\s+\\w+)\\s*\\)\\s*$");

    /** {@code SET 'chave' = 'valor'}: só o cliente SQL aceita; o executor aplica na configuração. */
    static final java.util.regex.Pattern SET = java.util.regex.Pattern.compile(
            "(?is)^SET\\s+'([^']+)'\\s*=\\s*'([^']*)'\\s*$");

    /** A chave e o valor de um {@code SET}, ou {@code null} se o comando não for um. */
    public static String[] comoSet(String comando) {
        java.util.regex.Matcher m = SET.matcher(comando.trim());
        return m.matches() ? new String[] {m.group(1), m.group(2)} : null;
    }

    public static boolean ehTempoDeEvento(String comando) {
        return comando.toUpperCase(Locale.ROOT).startsWith("TEMPO DE EVENTO");
    }

    public static boolean ehVisao(String comando) {
        String n = comando.toUpperCase(Locale.ROOT).replaceAll("\\s+", " ");
        return n.startsWith("CREATE TEMPORARY VIEW ") || n.startsWith("CREATE VIEW ");
    }

    /** Primeira linha útil, sem valores: para o log do executor. */
    public static String descrever(String comando) {
        String linha = comando.strip().split("\\R", 2)[0];
        String semLiterais = linha.replaceAll("'[^']*'", "'…'");
        return semLiterais.length() > 120 ? semLiterais.substring(0, 120) + "…" : semLiterais;
    }
}
