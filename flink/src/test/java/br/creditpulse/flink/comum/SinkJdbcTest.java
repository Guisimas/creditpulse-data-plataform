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

    @Test
    void todaConexaoTemKeepaliveELimiteDeEsperaMenorQueATransacaoDoKafka() {
        for (String url : new String[] {SinkJdbc.url(), SinkJdbc.urlSinkJava()}) {
            assertTrue(url.contains("&tcpKeepAlive=true"), url);
            assertTrue(url.contains("&connectTimeout=10"), url);
            assertTrue(url.contains("&socketTimeout=30"), url);
        }
        long todasAsTentativasMs = (SinkJdbc.lotes().getMaxRetries() + 1) * (30 + 10) * 1000L;
        assertTrue(todasAsTentativasMs < Long.parseLong(SinksKafka.TIMEOUT_TRANSACAO_MS),
                "a gravação presa não pode durar mais que a transação aberta");
    }
}
