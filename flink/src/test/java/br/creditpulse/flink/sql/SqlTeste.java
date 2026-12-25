package br.creditpulse.flink.sql;

import br.creditpulse.flink.comum.Ambiente;
import br.creditpulse.flink.comum.Funcoes;
import br.creditpulse.flink.comum.Produtos;
import br.creditpulse.flink.comum.Regras;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

/**
 * Roda só as visões ({@code CREATE TEMPORARY VIEW}) de um script de {@code flink/sql/}, sobre fontes
 * em memória registradas pelo teste com os mesmos nomes das tabelas do script, e coleta o resultado.
 */
final class SqlTeste {

    final StreamExecutionEnvironment env;
    final StreamTableEnvironment t;

    SqlTeste() {
        // A configuração de produção: com o estado padrão (heap), os testes não viam a perda de janelas
        // da decisão 16 do ADR 012. Só o reinício muda, para um erro falhar na hora.
        Configuration c = Ambiente.configuracaoSql("teste");
        c.set(RestartStrategyOptions.RESTART_STRATEGY, "none");
        env = StreamExecutionEnvironment.getExecutionEnvironment(c);
        env.setParallelism(1);
        t = StreamTableEnvironment.create(env);
        t.getConfig().set("table.local-time-zone", "UTC");
        Funcoes.registrar(t);
        t.executeSql("CREATE TEMPORARY VIEW produtos (produto_id, modalidade) AS SELECT * FROM ("
                + Produtos.comoValues(Produtos.carregar()) + ")");
    }

    static Map<String, String> variaveis(Map<String, String> trocas) {
        Map<String, String> ambiente = new HashMap<>(Map.of("PG_FLINK_SENHA", "teste",
                "ADLS_CONTA", "conta", "FLINK_SP_CLIENT_ID", "id", "FLINK_SP_CLIENT_SECRET", "segredo",
                "FLINK_SP_TENANT_ID", "tenant"));
        Map<String, String> v = ExecutorSql.variaveis(Regras.carregar(), ambiente);
        v.putAll(trocas);
        return v;
    }

    /** Executa as visões do script (com as variáveis de regras.toml mais as trocas). */
    void visoes(String job, Map<String, String> trocas) {
        String sql = ScriptSql.substituir(ExecutorSql.lerScript(job), variaveis(trocas));
        for (String comando : ScriptSql.comandos(sql)) {
            if (ScriptSql.ehVisao(comando)) {
                t.executeSql(comando);
            } else if (ScriptSql.ehTempoDeEvento(comando)) {
                ExecutorSql.tempoDeEvento(t, comando);
            }
        }
    }

    /** Todas as linhas emitidas (com o tipo de mudança), na ordem. */
    List<Row> mudancas(String visao) throws Exception {
        List<Row> linhas = new ArrayList<>();
        try (CloseableIterator<Row> it = t.toChangelogStream(t.from(visao)).executeAndCollect()) {
            it.forEachRemaining(linhas::add);
        }
        return linhas;
    }

    /** Estado final do changelog por chave (os campos {@code chave}). */
    Map<List<Object>, Row> estado(String visao, String... chave) throws Exception {
        Map<List<Object>, Row> estado = new LinkedHashMap<>();
        for (Row r : mudancas(visao)) {
            List<Object> k = new ArrayList<>();
            for (String c : chave) {
                k.add(r.getField(c));
            }
            switch (r.getKind()) {
                case INSERT, UPDATE_AFTER -> estado.put(k, r);
                default -> estado.remove(k);
            }
        }
        return estado;
    }
}
