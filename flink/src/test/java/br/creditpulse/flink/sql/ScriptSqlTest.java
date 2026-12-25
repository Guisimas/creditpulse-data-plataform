package br.creditpulse.flink.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ScriptSqlTest {

    @Test
    void substituiVariaveisERecusaAsQueFaltam() {
        assertEquals("SELECT 5", ScriptSql.substituir("SELECT ${velocity.limite}",
                Map.of("velocity.limite", "5")));
        assertThrows(IllegalArgumentException.class,
                () -> ScriptSql.substituir("SELECT ${nada}", Map.of()));
        assertEquals(List.of("a.b", "PG_FLINK_SENHA"),
                ScriptSql.variaveis("${a.b} ${PG_FLINK_SENHA} ${a.b}"));
    }

    @Test
    void divideComandosRespeitandoAspasEComentarios() {
        String sql = "-- comentário; com ponto e vírgula\nCREATE TABLE t (x INT) WITH ('a' = 'b;c');\n"
                + "BEGIN STATEMENT SET;\nINSERT INTO t SELECT 1;\nEND;\n";
        List<String> comandos = ScriptSql.comandos(sql);
        assertEquals(2, comandos.size());
        assertTrue(comandos.get(0).endsWith("('a' = 'b;c')"));
        assertTrue(ScriptSql.ehInsert(comandos.get(1)));
        assertTrue(ScriptSql.ehVisao("CREATE TEMPORARY VIEW v AS SELECT 1"));
    }

    @Test
    void descricaoDoLogNuncaMostraLiterais() {
        String d = ScriptSql.descrever("CREATE TABLE s WITH ('password' = 'segredo-123')");
        assertFalse(d.contains("segredo"));
    }
}
