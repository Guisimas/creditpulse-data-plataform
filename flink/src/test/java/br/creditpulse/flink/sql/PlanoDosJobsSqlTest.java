package br.creditpulse.flink.sql;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

import br.creditpulse.flink.comum.SerdesAvro.ClienteRegistro;
import java.util.List;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamStatementSet;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Cada job SQL montado como no envio real ({@link ExecutorSql#main} sem o {@code execute}): todo
 * comando do script passa pelo executor e o plano das inserções e dos alertas é gerado.
 * Os testes de visão não pegam um comando que só o envio executa (um {@code SET}, por exemplo).
 */
class PlanoDosJobsSqlTest {

    @ParameterizedTest
    @ValueSource(strings = {"carteira", "velocity", "concentracao", "espelho", "arquivamento",
        "teste_dominio"})
    void oScriptInteiroViraUmPlano(String job) {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);
        String sql = ScriptSql.substituir(ExecutorSql.lerScript(job), SqlTeste.variaveis(
                java.util.Map.of()));
        List<String> comandos = ScriptSql.comandos(sql);
        assertDoesNotThrow(() -> {
            ExecutorSql.fontes(tEnv, env, job, ClienteRegistro.url("http://localhost:1"),
                    br.creditpulse.flink.comum.Regras.carregar());
            StreamStatementSet conjunto = ExecutorSql.preparar(tEnv, comandos, job);
            ExecutorSql.anexarAlertas(tEnv, ClienteRegistro.url("http://localhost:1"), job);
            conjunto.attachAsDataStream();
            env.getStreamGraph();
        });
    }
}
