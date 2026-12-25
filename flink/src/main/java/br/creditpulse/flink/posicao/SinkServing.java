package br.creditpulse.flink.posicao;

import java.io.Serializable;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;

/**
 * Sink de {@code serving.posicao_contrato} (ADR 012, decisão 17). Ele acumula até {@code tamanho}
 * posições ou {@code intervaloMs}, como o lote do JDBC, e grava cada lote num único
 * comando de várias linhas. Dentro do lote fica só a última posição de cada contrato: o Postgres
 * recusa atualizar a mesma linha duas vezes num comando com ON CONFLICT, e a ordem por contrato vem
 * mantida da chave do {@code estado do contrato} (mesmo paralelismo, sem redistribuição). Como antes,
 * o lote é gravado no checkpoint, então nada se perde (pelo menos uma vez, com upsert idempotente).
 *
 * <p>Métricas (lidas por {@code python -m flink.metricas}): {@code servingLinhas}, {@code servingLotes}
 * e {@code servingMsGravando} (contadores) e {@code servingUltimoLoteMs}.
 */
public class SinkServing extends RichSinkFunction<Posicao> implements CheckpointedFunction {

    private static final long serialVersionUID = 1L;

    /** Grava um lote sem chaves repetidas; o JDBC fica em {@link GravadorServing}. */
    public interface Gravador extends Serializable {
        void abrir() throws Exception;

        void gravar(List<Posicao> lote) throws SQLException;

        void fechar();
    }

    private final Gravador gravador;
    private final int tamanho;
    private final long intervaloMs;
    private final int tentativas;
    private final long esperaMs;

    private transient LinkedHashMap<Long, Posicao> lote;
    private transient ScheduledExecutorService agenda;
    private transient volatile Exception falha;
    private transient volatile boolean fechado;
    private transient Counter linhas;
    private transient Counter lotes;
    private transient Counter msGravando;
    private transient volatile long ultimoLoteMs;

    public SinkServing(Gravador gravador, int tamanho, long intervaloMs, int tentativas, long esperaMs) {
        this.gravador = gravador;
        this.tamanho = tamanho;
        this.intervaloMs = intervaloMs;
        this.tentativas = tentativas;
        this.esperaMs = esperaMs;
    }

    @Override
    public void open(OpenContext contexto) throws Exception {
        lote = new LinkedHashMap<>();
        MetricGroup grupo = getRuntimeContext().getMetricGroup();
        linhas = grupo.counter("servingLinhas");
        lotes = grupo.counter("servingLotes");
        msGravando = grupo.counter("servingMsGravando");
        grupo.gauge("servingUltimoLoteMs", () -> ultimoLoteMs);
        gravador.abrir();
        if (intervaloMs > 0) {
            agenda = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "serving.posicao_contrato: lote por tempo");
                t.setDaemon(true);
                return t;
            });
            agenda.scheduleWithFixedDelay(() -> {
                synchronized (this) {
                    if (fechado || falha != null) {
                        return;
                    }
                    try {
                        descarregar();
                    } catch (Exception e) {
                        falha = e;
                    }
                }
            }, intervaloMs, intervaloMs, TimeUnit.MILLISECONDS);
        }
    }

    @Override
    public synchronized void invoke(Posicao p, Context contexto) throws Exception {
        verificar();
        lote.put(p.contratoId, p);
        if (lote.size() >= tamanho) {
            descarregar();
        }
    }

    @Override
    public void initializeState(FunctionInitializationContext contexto) {}

    @Override
    public synchronized void snapshotState(FunctionSnapshotContext contexto) throws Exception {
        verificar();
        descarregar();
    }

    @Override
    public void close() throws Exception {
        fechado = true;
        if (agenda != null) {
            agenda.shutdownNow();
        }
        try {
            synchronized (this) {
                if (falha == null && lote != null) {
                    descarregar();
                }
            }
        } finally {
            gravador.fechar();
        }
    }

    int pendentes() {
        return lote.size();
    }

    private void verificar() throws Exception {
        if (falha != null) {
            throw new RuntimeException("falha ao gravar serving.posicao_contrato", falha);
        }
    }

    private void descarregar() throws Exception {
        if (lote.isEmpty()) {
            return;
        }
        List<Posicao> posicoes = new ArrayList<>(lote.values());
        for (int i = 0; ; i++) {
            try {
                long inicio = System.nanoTime();
                gravador.gravar(posicoes);
                long ms = (System.nanoTime() - inicio) / 1_000_000;
                ultimoLoteMs = ms;
                msGravando.inc(ms);
                linhas.inc(posicoes.size());
                lotes.inc();
                lote.clear();
                return;
            } catch (SQLException e) {
                if (i >= tentativas) {
                    throw e;
                }
                Thread.sleep(esperaMs * (i + 1));
            }
        }
    }
}
