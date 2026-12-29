package br.creditpulse.flink.comum;

import java.util.HashMap;
import java.util.Map;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractUdfStreamOperator;
import org.apache.flink.streaming.api.operators.ChainingStrategy;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.TimestampedCollector;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.watermarkstatus.WatermarkStatus;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Decodifica {@code valido.*}, marca cada evento com o {@code commit_em} e emite o watermark: o do
 * {@link AlcanceDaLeitura} enquanto há acúmulo da subida e o do {@link AvancoOcioso} depois.
 *
 * <p>A última posição lida de cada partição fica no estado, no mesmo checkpoint que os offsets da
 * fonte. Roda com paralelismo 1, encadeada à fonte.
 */
public class LeituraOrdenada extends AbstractUdfStreamOperator<Evento, FlatMapFunction<Bruto, Evento>>
        implements OneInputStreamOperator<Bruto, Evento> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(LeituraOrdenada.class);
    /** Sem ler nada por este tempo, com partição faltando, o fim dela não vai chegar. */
    static final long DESISTENCIA_MS = 60_000;

    private final long atrasoMs;
    private final LimitesDosTopicos limites;

    private transient ListState<Tuple2<String, Long>> estado;
    private transient Map<String, Long> posicoes;
    private transient AlcanceDaLeitura alcance;
    private transient AvancoOcioso<Evento> aoVivo;
    private transient Saida saida;
    private transient TimestampedCollector<Evento> coletor;
    private transient long ultimaLeitura;
    private transient long emitido;

    public LeituraOrdenada(FlatMapFunction<Bruto, Evento> decodificar, long atrasoMs,
            LimitesDosTopicos limites) {
        super(decodificar);
        this.atrasoMs = atrasoMs;
        this.limites = limites;
        this.chainingStrategy = ChainingStrategy.ALWAYS;
    }

    @Override
    public void initializeState(StateInitializationContext contexto) throws Exception {
        super.initializeState(contexto);
        estado = contexto.getOperatorStateStore().getListState(
                new ListStateDescriptor<>("posicoes", Types.TUPLE(Types.STRING, Types.LONG)));
        posicoes = new HashMap<>();
        for (Tuple2<String, Long> p : estado.get()) {
            posicoes.put(p.f0, p.f1);
        }
        Map<String, long[]> intervalos = new HashMap<>();
        boolean retomado = contexto.isRestored();
        limites.ler().forEach((particao, l) -> {
            intervalos.put(particao, new long[] {l.inicio(), l.fim()});
            // Sem estado, a fonte parte do offset confirmado pelo grupo.
            if (!retomado && l.comitado() > 0) {
                posicoes.put(particao, l.comitado() - 1);
            }
        });
        alcance = new AlcanceDaLeitura(atrasoMs, posicoes, intervalos);
        LOG.info("leitura_iniciada retomado={} particoes_com_acumulo={}", retomado,
                alcance.particoesFaltando());
    }

    @Override
    public void open() throws Exception {
        super.open();
        aoVivo = new AvancoOcioso<>(atrasoMs, Ambiente.OCIOSIDADE.toMillis(), this::agora);
        saida = new Saida();
        coletor = new TimestampedCollector<>(output);
        ultimaLeitura = agora();
        emitido = Long.MIN_VALUE;
        agendar();
    }

    private long agora() {
        return getProcessingTimeService().getCurrentProcessingTime();
    }

    private void agendar() {
        long intervalo = Math.max(getExecutionConfig().getAutoWatermarkInterval(), 1);
        getProcessingTimeService().registerTimer(agora() + intervalo, instante -> {
            marcar();
            agendar();
        });
    }

    @Override
    public void processElement(StreamRecord<Bruto> registro) throws Exception {
        Bruto b = registro.getValue();
        String particao = LimitesDosTopicos.chave(b.topico, b.particao);
        long[] maior = {Long.MIN_VALUE};
        userFunction.flatMap(b, new Collector<>() {
            @Override
            public void collect(Evento e) {
                maior[0] = Math.max(maior[0], e.commitEm);
                aoVivo.onEvent(e, e.commitEm, saida);
                coletor.setAbsoluteTimestamp(e.commitEm);
                coletor.collect(e);
            }

            @Override
            public void close() {}
        });
        posicoes.merge(particao, b.offset, Math::max);
        ultimaLeitura = agora();
        if (!alcance.emDia()) {
            alcance.leu(particao, b.offset, maior[0] == Long.MIN_VALUE ? null : maior[0]);
            if (alcance.emDia()) {
                LOG.info("acumulo_lido");
            }
        }
    }

    private void marcar() {
        if (!alcance.emDia()) {
            if (agora() - ultimaLeitura < DESISTENCIA_MS) {
                saida.emitWatermark(alcance.watermark());
                return;
            }
            LOG.warn("acumulo_abandonado particoes={}", alcance.particoesFaltando());
            alcance.desistir();
        }
        aoVivo.onPeriodicEmit(saida);
    }

    /** O tempo de evento nasce aqui: da fonte, só passa o fim do fluxo. */
    @Override
    public void processWatermark(Watermark marca) throws Exception {
        if (marca.getTimestamp() == Long.MAX_VALUE) {
            super.processWatermark(marca);
        }
    }

    @Override
    public void processWatermarkStatus(WatermarkStatus status) {
        // A leitura nunca fica ociosa para o Flink: parada, o watermark segue o relógio.
    }

    @Override
    public void snapshotState(StateSnapshotContext contexto) throws Exception {
        super.snapshotState(contexto);
        estado.clear();
        for (Map.Entry<String, Long> p : posicoes.entrySet()) {
            estado.add(Tuple2.of(p.getKey(), p.getValue()));
        }
    }

    private final class Saida implements WatermarkOutput {
        @Override
        public void emitWatermark(org.apache.flink.api.common.eventtime.Watermark marca) {
            emitWatermark(marca.getTimestamp());
        }

        void emitWatermark(long instante) {
            if (instante > emitido) {
                emitido = instante;
                output.emitWatermark(new Watermark(instante));
            }
        }

        @Override
        public void markIdle() {}

        @Override
        public void markActive() {}
    }
}
