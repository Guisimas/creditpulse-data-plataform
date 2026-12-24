package br.creditpulse.flink.validador;

import br.creditpulse.flink.comum.Bruto;
import br.creditpulse.flink.comum.ConversorValido;
import br.creditpulse.flink.comum.Dlq;
import br.creditpulse.flink.comum.Evento;
import br.creditpulse.flink.comum.MensagemKafka;
import br.creditpulse.flink.comum.SerdesAvro;
import br.creditpulse.flink.comum.SerdesAvro.ClienteRegistro;
import br.creditpulse.flink.comum.SerdesAvro.Decodificado;
import br.creditpulse.flink.comum.SerdesAvro.FalhaDecodificacao;
import br.creditpulse.flink.comum.Tabelas;
import java.time.Clock;
import java.util.HashMap;
import java.util.Set;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * DQ-01: byte mágico, id de schema conhecido e desserialização com o schema registrado,
 * na chave e no valor. Uma mensagem que não decodifica vai para a {@code dlq.cdc} com os bytes
 * originais e os cabeçalhos de DLQ. As que decodificam viram {@link Evento}.
 */
public class Decodificacao extends ProcessFunction<Bruto, Evento> {

    private static final long serialVersionUID = 1L;
    public static final OutputTag<MensagemKafka> DLQ = new OutputTag<>("dlq-cdc") {};
    private static final Set<String> OPERACOES = Set.of("c", "u", "d", "r");

    private final ClienteRegistro registro;
    private final Clock relogio;
    private transient SerdesAvro.Decodificador decodificador;
    private transient Counter reprovados;

    public Decodificacao(ClienteRegistro registro) {
        this(registro, Clock.systemUTC());
    }

    public Decodificacao(ClienteRegistro registro, Clock relogio) {
        this.registro = registro;
        this.relogio = relogio;
    }

    @Override
    public void open(OpenContext contexto) {
        decodificador = new SerdesAvro.Decodificador(registro.criar());
        reprovados = getRuntimeContext().getMetricGroup()
                .addGroup("regra", "DQ-01").counter("creditpulse_dq_reprovados_total");
    }

    @Override
    public void processElement(Bruto b, Context ctx, Collector<Evento> saida) {
        if (b.valor == null) {
            return; // tombstone depois de um DELETE: não é dado
        }
        try {
            if (b.chave != null) {
                decodificador.decodificar(b.chave);
            }
            Decodificado v = decodificador.decodificar(b.valor);
            if (!(v.valor() instanceof GenericRecord envelope)
                    || envelope.getSchema().getField("op") == null) {
                throw new FalhaDecodificacao("valor não é um envelope do Debezium", v.schemaId());
            }
            String op = String.valueOf(envelope.get("op"));
            if (!OPERACOES.contains(op)) {
                throw new FalhaDecodificacao("operação desconhecida: " + op, v.schemaId());
            }
            Object linha = envelope.get("d".equals(op) ? "before" : "after");
            if (!(linha instanceof GenericRecord registro)) {
                throw new FalhaDecodificacao("envelope sem a linha da operação " + op, v.schemaId());
            }
            GenericRecord fonte = (GenericRecord) envelope.get("source");
            Evento e = new Evento();
            e.tabela = Tabelas.deTopico(b.topico);
            e.op = op;
            Object lsn = fonte.get("lsn");
            e.lsn = lsn == null ? 0L : ((Number) lsn).longValue();
            Object tx = fonte.get("txId");
            e.txId = tx == null ? null : ((Number) tx).longValue();
            e.commitEm = ((Number) fonte.get("ts_ms")).longValue();
            e.origemTopico = b.topico;
            e.origemParticao = b.particao;
            e.origemOffset = b.offset;
            e.contratoVersao = v.schemaId();
            e.colunas = ConversorValido.colunasDeCaptura(registro);
            e.chaveBruta = b.chave;
            e.valorBruto = b.valor;
            e.cabecalhos = new HashMap<>(b.cabecalhos);
            saida.collect(e);
        } catch (FalhaDecodificacao f) {
            reprovados.inc();
            MensagemKafka m = Dlq.cdc(b.topico, b.particao, b.offset, b.chave, b.valor, "DQ-01",
                    f.getMessage(), Dlq.DESCONHECIDO, relogio);
            b.cabecalhos.forEach(m::cabecalho);
            ctx.output(DLQ, m);
        } catch (RuntimeException f) {
            reprovados.inc();
            MensagemKafka m = Dlq.cdc(b.topico, b.particao, b.offset, b.chave, b.valor, "DQ-01",
                    "conversão falhou: " + f.getClass().getSimpleName(), Dlq.DESCONHECIDO, relogio);
            b.cabecalhos.forEach(m::cabecalho);
            ctx.output(DLQ, m);
        }
    }
}
