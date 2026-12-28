package br.creditpulse.flink.comum;

import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;

/**
 * Conexão e lotes da escrita no serving: papel {@code flink_writer}, lote de até 500
 * linhas ou 1 s e 5 tentativas (o conector espera um pouco mais a cada tentativa). As variáveis
 * chegam ao contêiner pelo compose; a senha nunca vai para log nem para argumento de submissão.
 */
public final class SinkJdbc {

    /**
     * A rede entre a VM e o Postgres corta conexões ociosas sem avisar. Sem estes limites, o comando
     * seguinte esperava ~16 min até o TCP desistir, mais que os 10 min da transação do Kafka, e os
     * eventos de domínio dela se perdiam. O keepalive evita a ociosidade (o intervalo vem dos
     * {@code sysctls} do compose; o padrão do Linux é 2 h). Se a conexão cair mesmo assim, o
     * {@code socketTimeout} devolve o erro em 30 s, e o sink reconecta e grava de novo.
     */
    static final String LIMITES = "&tcpKeepAlive=true&connectTimeout=10&socketTimeout=30";

    private SinkJdbc() {}

    /** URL dos sinks SQL, que reduzem o lote pela chave primária antes de gravar. */
    public static String url() {
        return url(true);
    }

    /**
     * Com {@code reescrever}, o driver junta o lote num único INSERT de várias linhas. Um sink que
     * pode mandar a mesma chave duas vezes no lote com ON CONFLICT DO UPDATE (o Java da posição)
     * precisa de {@code false}: o Postgres recusa atualizar a mesma linha duas vezes num comando.
     */
    public static String url(boolean reescrever) {
        String host = System.getenv().getOrDefault("PG_HOST", "localhost");
        String porta = System.getenv().getOrDefault("PG_PORTA", "5432");
        String banco = System.getenv().getOrDefault("PG_BANCO_SERVING", "serving");
        boolean local = host.equals("localhost") || host.equals("127.0.0.1") || host.equals("postgres");
        String ssl = System.getenv().getOrDefault("PG_SSLMODE", local ? "prefer" : "require");
        return "jdbc:postgresql://" + host + ":" + porta + "/" + banco + "?sslmode=" + ssl
                + "&ApplicationName=creditpulse-flink&reWriteBatchedInserts=" + reescrever + LIMITES;
    }

    public static String usuario() {
        return System.getenv().getOrDefault("PG_FLINK_USUARIO", "flink_writer");
    }

    public static String senha() {
        String senha = System.getenv("PG_FLINK_SENHA");
        if (senha == null || senha.isBlank()) {
            throw new IllegalStateException("PG_FLINK_SENHA ausente no ambiente do Flink: rode `make env`");
        }
        return senha;
    }

    /** URL de um sink Java que não deduplica o lote: comandos separados, na ordem de chegada. */
    static String urlSinkJava() {
        return url(false);
    }

    public static JdbcConnectionOptions conexao() {
        return new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                .withUrl(urlSinkJava())
                .withDriverName("org.postgresql.Driver")
                .withUsername(usuario())
                .withPassword(senha())
                .withConnectionCheckTimeoutSeconds(30)
                .build();
    }

    public static JdbcExecutionOptions lotes() {
        return JdbcExecutionOptions.builder()
                .withBatchSize(500)
                .withBatchIntervalMs(1000)
                .withMaxRetries(5)
                .build();
    }
}
