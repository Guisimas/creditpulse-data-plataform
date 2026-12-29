package br.creditpulse.flink.sql;

import br.creditpulse.flink.comum.Ambiente;
import br.creditpulse.flink.comum.ConversorDominio;
import br.creditpulse.flink.comum.Dlq;
import br.creditpulse.flink.comum.EventoDominio;
import br.creditpulse.flink.comum.Funcoes;
import br.creditpulse.flink.comum.MensagemKafka;
import br.creditpulse.flink.comum.Produtos;
import br.creditpulse.flink.comum.Regras;
import br.creditpulse.flink.comum.SaidaDominio;
import br.creditpulse.flink.comum.SerdesAvro.ClienteRegistro;
import br.creditpulse.flink.comum.SinksKafka;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamStatementSet;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Roda {@code flink/sql/<job>.sql}: substitui as variáveis de
 * regras.toml e do ambiente, registra as funções e a tabela {@code produtos}, executa as DDLs e as
 * visões, e junta todo INSERT num conjunto único. Convenção dos alertas: se o script
 * define as visões {@code alertas_validos} e {@code alertas_invalidos}, as válidas vão para
 * {@code credito.alerta.v1} pelo serializador Java (o formato SQL não grava enum) e as inválidas,
 * em JSON, para {@code dlq.dominio}.
 */
public final class ExecutorSql {

    private static final Logger LOG = LoggerFactory.getLogger(ExecutorSql.class);
    public static final String PASTA_IMAGEM = "/opt/flink/creditpulse/sql";
    public static final String VALIDOS = "alertas_validos";
    public static final String INVALIDOS = "alertas_invalidos";
    /** Variáveis de ambiente que um script pode usar. */
    static final Set<String> AMBIENTE = Set.of("KAFKA_BOOTSTRAP", "REGISTRO_SCHEMAS", "PG_HOST",
            "PG_PORTA", "PG_BANCO_SERVING", "PG_FLINK_USUARIO", "PG_FLINK_SENHA", "PG_SSLMODE",
            "JDBC_URL_SERVING", "ADLS_CONTA", "FLINK_SP_CLIENT_ID", "FLINK_SP_CLIENT_SECRET",
            "FLINK_SP_TENANT_ID", "AMBIENTE", "ARQUIVO_URI");

    private ExecutorSql() {}

    public static void main(String[] args) throws Exception {
        String job = argumento(args, "--job");
        Regras regras = Regras.carregar();
        StreamExecutionEnvironment env = Ambiente.criarSql(job);
        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);
        String sql = ScriptSql.substituir(lerScript(job), variaveis(regras, System.getenv()));
        ClienteRegistro registro = ClienteRegistro.url(Ambiente.registro());
        fontes(tEnv, env, job, registro, regras);
        StreamStatementSet conjunto = preparar(tEnv, ScriptSql.comandos(sql), job);
        anexarAlertas(tEnv, registro, job);
        conjunto.attachAsDataStream();
        env.execute(job);
    }

    /** Fontes que o script usa sem declarar, porque precisam de mais que uma tabela Kafka. */
    static void fontes(StreamTableEnvironment tEnv, StreamExecutionEnvironment env, String job,
            ClienteRegistro registro, Regras regras) {
        if ("concentracao".equals(job)) {
            Originacao.registrar(tEnv, env, job, registro, regras);
        }
    }

    static String argumento(String[] args, String nome) {
        List<String> lista = Arrays.asList(args);
        int i = lista.indexOf(nome);
        if (i < 0 || i + 1 >= lista.size()) {
            throw new IllegalArgumentException("uso: ExecutorSql --job <nome>");
        }
        return lista.get(i + 1);
    }

    /** Script da imagem, se existir; senão, a cópia empacotada no jar. */
    static String lerScript(String job) {
        if (!job.matches("[a-z_]+")) {
            throw new IllegalArgumentException("nome de job inválido: " + job);
        }
        Path arquivo = Path.of(PASTA_IMAGEM, job + ".sql");
        try {
            if (Files.exists(arquivo)) {
                return Files.readString(arquivo, StandardCharsets.UTF_8);
            }
            try (InputStream in = ExecutorSql.class.getResourceAsStream("/sql/" + job + ".sql")) {
                if (in == null) {
                    throw new IllegalArgumentException("script ausente: " + job + ".sql");
                }
                return new String(in.readAllBytes(), StandardCharsets.UTF_8);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Variáveis do script: {@code secao.chave} de regras.toml e as do ambiente permitidas. */
    static Map<String, String> variaveis(Regras regras, Map<String, String> ambiente) {
        Map<String, String> v = new HashMap<>(regras.variaveis());
        v.put("KAFKA_BOOTSTRAP", Ambiente.kafka());
        v.put("REGISTRO_SCHEMAS", Ambiente.registro());
        v.put("JDBC_URL_SERVING", br.creditpulse.flink.comum.SinkJdbc.url());
        v.put("PG_FLINK_USUARIO", br.creditpulse.flink.comum.SinkJdbc.usuario());
        // Contratos de domínio como schema de leitura explícito: o formato SQL só lê os enums com o
        // schema do escritor. Aspas simples dobradas para o literal SQL.
        v.put("contrato.alerta", contratoComoLiteral("credito.alerta.v1-value"));
        v.put("contrato.faixa", contratoComoLiteral("credito.contrato.faixa_atraso.v1-value"));
        for (Map.Entry<String, String> e : ambiente.entrySet()) {
            if (AMBIENTE.contains(e.getKey())) {
                v.put(e.getKey(), e.getValue());
            }
        }
        v.put("ARQUIVO_DESTINO", destinoDoArquivo(ambiente));
        // Metadado do arquivo: o horário de início do job identifica a
        // sessão. Fica fixo no plano, então uma retomada do checkpoint mantém o mesmo valor.
        v.put("SESSAO_ID", java.time.Instant.now().truncatedTo(java.time.temporal.ChronoUnit.SECONDS)
                .toString());
        return v;
    }

    /** O ADLS (container bronze) ou, nos testes, o diretório de {@code ARQUIVO_URI}. */
    static String destinoDoArquivo(Map<String, String> ambiente) {
        String uri = ambiente.get("ARQUIVO_URI");
        if (uri != null && !uri.isBlank()) {
            return uri.replaceAll("/+$", "");
        }
        String conta = ambiente.getOrDefault("ADLS_CONTA", "");
        return "abfss://bronze@" + conta + ".dfs.core.windows.net";
    }

    static String contratoComoLiteral(String subject) {
        return br.creditpulse.flink.comum.SerdesAvro.contrato("dominio", subject).toString()
                .replace("'", "''");
    }

    /**
     * Registra funções e {@code produtos}, executa DDLs e visões e devolve o conjunto com os INSERT.
     * O log mostra só a primeira linha de cada comando, sem literais (nunca a senha).
     */
    public static StreamStatementSet preparar(StreamTableEnvironment tEnv, List<String> comandos,
            String job) {
        // Tempo de evento em UTC e ociosidade de 30 s em toda fonte.
        tEnv.getConfig().set("table.local-time-zone", "UTC");
        tEnv.getConfig().set("table.exec.source.idle-timeout", "30 s");
        Funcoes.registrar(tEnv);
        tEnv.executeSql("CREATE TEMPORARY VIEW produtos (produto_id, modalidade) AS SELECT * FROM ("
                + Produtos.comoValues(Produtos.carregar()) + ")");
        StreamStatementSet conjunto = tEnv.createStatementSet();
        int inserts = 0;
        for (String comando : comandos) {
            String[] set = ScriptSql.comoSet(comando);
            if (set != null) {
                // O executeSql do TableEnvironment recusa SET (é do cliente SQL).
                tEnv.getConfig().set(set[0], set[1]);
            } else if (ScriptSql.ehInsert(comando)) {
                conjunto.addInsertSql(comando);
                inserts++;
            } else if (ScriptSql.ehTempoDeEvento(comando)) {
                tempoDeEvento(tEnv, comando);
            } else {
                tEnv.executeSql(comando);
            }
            LOG.info("sql_comando job={} comando={}", job, ScriptSql.descrever(comando));
        }
        LOG.info("sql_pronto job={} comandos={} inserts={}", job, comandos.size(), inserts);
        return conjunto;
    }

    /**
     * Executa {@code TEMPO DE EVENTO <nova> SOBRE <visao> (<coluna>, INTERVAL ...)}: passa a visão
     * (só inserções) por um DataStream e a registra de novo com {@code <coluna>} como tempo de
     * evento e watermark de atraso limitado. Usado depois de um join regular (concentração).
     */
    public static void tempoDeEvento(StreamTableEnvironment tEnv, String comando) {
        java.util.regex.Matcher m = ScriptSql.TEMPO_DE_EVENTO.matcher(comando.trim());
        if (!m.matches()) {
            throw new IllegalArgumentException("TEMPO DE EVENTO mal formado: " + ScriptSql.descrever(comando));
        }
        String nova = m.group(1);
        String visao = m.group(2);
        String coluna = m.group(3);
        String atraso = m.group(4);
        DataStream<Row> linhas = tEnv.toDataStream(tEnv.from(visao));
        tEnv.createTemporaryView(nova, tEnv.fromDataStream(linhas,
                org.apache.flink.table.api.Schema.newBuilder()
                        .watermark(coluna, "`" + coluna + "` - " + atraso).build()));
    }

    /** Liga as visões de alertas ao serializador Java, se o script as definir. */
    public static void anexarAlertas(StreamTableEnvironment tEnv, ClienteRegistro registro, String job) {
        List<String> tabelas = Arrays.asList(tEnv.listTables());
        if (!tabelas.contains(VALIDOS) && !tabelas.contains(INVALIDOS)) {
            return;
        }
        Clock relogio = Clock.systemUTC();
        DataStream<MensagemKafka> saida = null;
        if (tabelas.contains(VALIDOS)) {
            SingleOutputStreamOperator<MensagemKafka> validos = tEnv.toDataStream(tEnv.from(VALIDOS))
                    .map(ExecutorSql::eventoDeAlerta).name("alertas válidos").uid(job + "-alertas")
                    .process(new SaidaDominio(registro)).name("serializar credito.alerta.v1")
                    .uid(job + "-serializar");
            validos.sinkTo(SinksKafka.sink(job, DeliveryGuarantee.EXACTLY_ONCE))
                    .name("credito.alerta.v1").uid(job + "-sink-alertas");
            saida = validos.getSideOutput(SaidaDominio.DLQ);
        }
        if (tabelas.contains(INVALIDOS)) {
            Table invalidos = tEnv.from(INVALIDOS);
            DataStream<MensagemKafka> dlq = tEnv.toDataStream(invalidos)
                    .map(r -> mensagemInvalida(r, relogio)).name("alertas inválidos")
                    .uid(job + "-invalidos");
            saida = saida == null ? dlq : saida.union(dlq);
        }
        saida.sinkTo(SinksKafka.sink(job + "-dlq", DeliveryGuarantee.AT_LEAST_ONCE))
                .name("dlq.dominio").uid(job + "-sink-dlq");
    }

    /** Uma linha de {@code alertas_validos} (colunas com os nomes do contrato) → evento. */
    public static EventoDominio eventoDeAlerta(Row linha) {
        Map<String, Object> campos = campos(linha);
        String id = String.valueOf(campos.get("alerta_id"));
        EventoDominio e = new EventoDominio(SaidaDominio.ALERTA, id, id);
        campos.forEach(e::campo);
        return e;
    }

    /** Uma linha de {@code alertas_invalidos} (colunas do alerta + {@code erro}) → DLQ. */
    public static MensagemKafka mensagemInvalida(Row linha, Clock relogio) {
        Map<String, Object> campos = campos(linha);
        Object erro = campos.remove("erro");
        Object id = campos.get("alerta_id");
        return Dlq.dominio(id == null ? null : id.toString(), ConversorDominio.json(campos),
                Dlq.NAO_SE_APLICA, Dlq.NAO_SE_APLICA, Dlq.NAO_SE_APLICA,
                erro == null ? "alerta inválido" : erro.toString(), Dlq.NAO_SE_APLICA, relogio);
    }

    private static Map<String, Object> campos(Row linha) {
        Map<String, Object> campos = new LinkedHashMap<>();
        for (String nome : linha.getFieldNames(true)) {
            Object v = linha.getField(nome);
            if (v instanceof LocalDateTime ldt) {
                v = ldt.toInstant(ZoneOffset.UTC).toEpochMilli();
            }
            campos.put(nome, v);
        }
        return campos;
    }
}
