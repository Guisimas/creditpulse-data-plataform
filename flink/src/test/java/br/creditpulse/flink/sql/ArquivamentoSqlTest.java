package br.creditpulse.flink.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import br.creditpulse.flink.comum.Funcoes;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Parquet por tabela e dia simulado, `_SUCCESS` e nenhuma perda nem duplicidade na retomada. */
class ArquivamentoSqlTest {

    private static final int LINHAS = 3_000;
    private static final AtomicBoolean FALHOU = new AtomicBoolean(false);
    private static final AtomicBoolean CHECKPOINT_OK = new AtomicBoolean(false);

    /** Linha do calendário validado; falha uma vez, logo depois do primeiro checkpoint confirmado. */
    static final class Linha extends RichMapFunction<Long, Row> implements CheckpointListener {
        @Override
        public Row map(Long n) throws Exception {
            if (CHECKPOINT_OK.get() && FALHOU.compareAndSet(false, true)) {
                throw new IllegalStateException("falha provocada pelo teste");
            }
            Thread.sleep(n % 50 == 0 ? 5 : 0);
            LocalDate dia = LocalDate.of(2026, 3, 1).plusDays(n % 3);
            LocalDateTime commit = dia.atTime(12, 0).plusSeconds(n);
            return Row.of(dia, commit, "c", n, null, commit, dia, "valido.core.calendario_operacional",
                    0, n, 1);
        }

        @Override
        public void notifyCheckpointComplete(long id) {
            CHECKPOINT_OK.set(true);
        }
    }

    private static String script(Path destino) {
        Map<String, String> v = SqlTeste.variaveis(Map.of("ARQUIVO_DESTINO", destino.toUri().toString()
                .replaceAll("/+$", ""), "SESSAO_ID", "2026-12-13T12:00:00Z"));
        return ScriptSql.substituir(ExecutorSql.lerScript("arquivamento"), v)
                .replace("'sink.partition-commit.delay' = '2 min'", "'sink.partition-commit.delay' = '0 s'");
    }

    @Test
    void retomadaNaoPerdeNemDuplicaEParticaoRecebeSuccess(@TempDir Path destino) throws Exception {
        Configuration conf = new Configuration();
        conf.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
        conf.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 2);
        conf.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ofMillis(100));
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(conf);
        env.setParallelism(1);
        env.enableCheckpointing(200);
        StreamTableEnvironment t = StreamTableEnvironment.create(env);
        t.getConfig().set("table.local-time-zone", "UTC");
        Funcoes.registrar(t);
        t.createTemporaryView("fonte_calendario_operacional", env.fromSequence(1, LINHAS)
                .map(new Linha())
                .returns(Types.ROW_NAMED(new String[] {"data_referencia", "fechado_em", "op", "lsn", "tx_id",
                    "commit_em", "dia_simulado", "origem_topico", "origem_particao", "origem_offset",
                    "contrato_versao"}, Types.LOCAL_DATE, Types.LOCAL_DATE_TIME, Types.STRING, Types.LONG,
                        Types.LONG, Types.LOCAL_DATE_TIME, Types.LOCAL_DATE, Types.STRING, Types.INT, Types.LONG,
                        Types.INT)),
                Schema.newBuilder().column("data_referencia", "DATE").column("fechado_em", "TIMESTAMP(3)")
                        .column("op", "STRING").column("lsn", "BIGINT").column("tx_id", "BIGINT")
                        .column("commit_em", "TIMESTAMP(3)").column("dia_simulado", "DATE")
                        .column("origem_topico", "STRING").column("origem_particao", "INT")
                        .column("origem_offset", "BIGINT").column("contrato_versao", "INT").build());
        String insert = null;
        for (String comando : ScriptSql.comandos(script(destino))) {
            if (comando.contains("arquivo_calendario_operacional")) {
                if (ScriptSql.ehInsert(comando)) {
                    insert = comando;
                } else {
                    t.executeSql(comando);
                }
            }
        }
        t.executeSql(insert).await();
        assertTrue(FALHOU.get(), "o teste precisa ter provocado a falha depois de um checkpoint");

        Path tabela = destino.resolve("historico/cdc/calendario_operacional");
        List<String> particoes = new ArrayList<>();
        try (Stream<Path> s = Files.list(tabela)) {
            s.forEach(p -> particoes.add(p.getFileName().toString()));
        }
        particoes.sort(null);
        assertEquals(List.of("data=2026-03-01", "data=2026-03-02", "data=2026-03-03"), particoes);
        for (String p : particoes) {
            assertTrue(Files.exists(tabela.resolve(p).resolve("_SUCCESS")), p + " sem _SUCCESS");
        }

        TableEnvironment lote = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        lote.executeSql("CREATE TABLE lido (data_referencia DATE, lsn BIGINT, dia_simulado DATE, "
                + "sessao_id STRING, data STRING) PARTITIONED BY (data) WITH ('connector' = 'filesystem', "
                + "'path' = '" + tabela.toUri() + "', 'format' = 'parquet')");
        try (CloseableIterator<Row> it = lote.executeSql("SELECT COUNT(*), COUNT(DISTINCT lsn), "
                + "MIN(sessao_id), COUNT(*) FILTER (WHERE data <> CAST(dia_simulado AS STRING)) FROM lido")
                .collect()) {
            Row r = it.next();
            assertEquals((long) LINHAS, r.getField(0), "linhas no arquivo");
            assertEquals((long) LINHAS, r.getField(1), "lsn distintos (sem duplicidade)");
            assertEquals("2026-12-13T12:00:00Z", r.getField(2));
            assertEquals(0L, r.getField(3), "a partição é o dia simulado");
        }
    }
}
