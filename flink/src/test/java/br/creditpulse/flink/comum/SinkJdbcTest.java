package br.creditpulse.flink.comum;

import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class SinkJdbcTest {

    @Test
    void sinkJavaDaPosicaoNaoJuntaOLoteNumUnicoInsert() {
        // O mesmo contrato duas vezes no lote com ON CONFLICT DO UPDATE num INSERT de várias linhas
        // é recusado pelo Postgres ("cannot affect row a second time"): o sink Java não reescreve.
        assertTrue(SinkJdbc.urlSinkJava().contains("reWriteBatchedInserts=false"));
        // Os sinks SQL reduzem o lote pela chave e podem reescrever.
        assertTrue(SinkJdbc.url().contains("reWriteBatchedInserts=true"));
    }
}
