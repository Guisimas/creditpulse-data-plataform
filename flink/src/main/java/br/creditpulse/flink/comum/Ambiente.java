package br.creditpulse.flink.comum;

import java.time.Duration;
import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Configuração comum dos jobs: checkpoint de 30 s
 * EXACTLY_ONCE, RocksDB incremental, reinício com espera crescente e sem limite de tentativas, paralelismo 1 e watermark com
 * ociosidade de 10 s nas fontes dos jobs Java.
 */
public final class Ambiente {

    public static final Duration CHECKPOINT = Duration.ofSeconds(30);
    /**
     * Um evento isolado espera a ociosidade no validador e outra vez na posição, antes de ser gravado:
     * com 30 s em cada um, só essa espera passava dos 60 s aceitos (ADR 014, decisão 10).
     */
    public static final Duration OCIOSIDADE = Duration.ofSeconds(10);

    private Ambiente() {}

    public static String kafka() {
        return System.getenv().getOrDefault("KAFKA_BOOTSTRAP", "redpanda:9092");
    }

    public static String registro() {
        return System.getenv().getOrDefault("REGISTRO_SCHEMAS", "http://redpanda:8081");
    }

    public static Configuration configuracao(String job) {
        Configuration c = new Configuration();
        c.set(PipelineOptions.NAME, job);
        c.set(StateBackendOptions.STATE_BACKEND, "rocksdb");
        c.set(CheckpointingOptions.INCREMENTAL_CHECKPOINTS, true);
        // Temporizadores na heap: no RocksDB cada um custa leituras e escritas a mais. Com um
        // temporizador ativo por chave (ADR 012, decisão 12), são poucos mesmo no retrato.
        c.setString("state.backend.rocksdb.timer-service.factory", "HEAP");
        // Memtable de 8 MB, no lugar de 64 MB. O RocksDB reserva memória em blocos de 1/8 da memtable, e
        // um bloco de 8 MB por estado não cabe na cota do slot (~23 MB): com três estados em uso, cada
        // gravação forçava uma descarga em disco. A `concentracao` levava ~10 s por janela diária, com o
        // checkpoint parado por mais de 10 minutos (ADR 014).
        c.setString("state.backend.rocksdb.writebuffer.size", "8mb");
        // Checkpoint alinhado. O não alinhado com temporizadores interrompíveis (FLIP-443,
        // experimental no 1.20) travou o validador no retrato em volume cheio: um checkpoint ficou
        // pendente sem nenhuma confirmação, o disparo dos temporizadores parou à espera de buffer de
        // rede e o fluxo inteiro parou (ADR 012, decisão 12).
        // Sem limite de tentativas: com 10 × 10 s, um banco fora por 2 minutos derrubava o job de vez.
        // Um defeito permanente continua visível, porque o job fora do ar dispara alerta (ADR 014).
        c.set(RestartStrategyOptions.RESTART_STRATEGY, "exponential-delay");
        c.set(RestartStrategyOptions.RESTART_STRATEGY_EXPONENTIAL_DELAY_INITIAL_BACKOFF,
                Duration.ofSeconds(1));
        c.set(RestartStrategyOptions.RESTART_STRATEGY_EXPONENTIAL_DELAY_MAX_BACKOFF,
                Duration.ofSeconds(60));
        c.set(RestartStrategyOptions.RESTART_STRATEGY_EXPONENTIAL_DELAY_BACKOFF_MULTIPLIER, 2.0);
        c.set(RestartStrategyOptions.RESTART_STRATEGY_EXPONENTIAL_DELAY_RESET_BACKOFF_THRESHOLD,
                Duration.ofMinutes(5));
        return c;
    }

    /**
     * A configuração dos jobs SQL: temporizadores no RocksDB, não na heap. Com o RocksDB e os
     * temporizadores na heap, as janelas do Flink SQL 1.20 perdem quase todos os disparos, sem erro
     * nem descarte: era por isso que as rajadas ficavam sem alerta (ADR 012, decisão 16). Os jobs Java
     * seguem com a heap.
     */
    public static Configuration configuracaoSql(String job) {
        Configuration c = configuracao(job);
        c.setString("state.backend.rocksdb.timer-service.factory", "ROCKSDB");
        return c;
    }

    public static StreamExecutionEnvironment criar(String job) {
        return criar(configuracao(job));
    }

    public static StreamExecutionEnvironment criarSql(String job) {
        return criar(configuracaoSql(job));
    }

    private static StreamExecutionEnvironment criar(Configuration configuracao) {
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(configuracao);
        env.enableCheckpointing(CHECKPOINT.toMillis(), CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(5_000);
        // Um checkpoint lento (o retrato) não derruba o job: com 0 falhas toleradas, ele voltava do
        // checkpoint anterior e refazia o mesmo disparo de temporizadores, sem sair do lugar.
        env.getCheckpointConfig().setCheckpointTimeout(Duration.ofMinutes(30).toMillis());
        env.getCheckpointConfig().setTolerableCheckpointFailureNumber(3);
        env.setParallelism(1);
        return env;
    }

    /**
     * Watermark com atraso fixo sobre o tempo de evento que, depois de {@link #OCIOSIDADE} sem eventos, avança com o
     * tempo de processamento ({@link AvancoOcioso}), para nunca reter os últimos eventos.
     */
    public static <T> WatermarkStrategy<T> watermark(
            Duration atraso, SerializableTimestampAssigner<T> tempoDeEvento) {
        long atrasoMs = atraso.toMillis();
        long ociosidadeMs = OCIOSIDADE.toMillis();
        return WatermarkStrategy.<T>forGenerator(contexto ->
                        new AvancoOcioso<>(atrasoMs, ociosidadeMs, System::currentTimeMillis))
                .withTimestampAssigner(tempoDeEvento);
    }
}
