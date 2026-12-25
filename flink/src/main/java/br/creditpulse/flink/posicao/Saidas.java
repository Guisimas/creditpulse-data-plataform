package br.creditpulse.flink.posicao;

import br.creditpulse.flink.comum.MensagemKafka;
import br.creditpulse.flink.comum.SerdesAvro;
import br.creditpulse.flink.comum.SerdesAvro.ClienteRegistro;
import br.creditpulse.flink.comum.SinkJdbc;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import java.sql.Date;
import org.apache.avro.generic.GenericData;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;

/** Saídas da posição: upsert em {@code serving.posicao_contrato} e {@code interno.posicao_contrato}. */
public final class Saidas {

    public static final String TOPICO_INTERNO = "interno.posicao_contrato";

    private Saidas() {}

    /** Upsert em lote de várias linhas, sem chave repetida no lote (ADR 012, decisão 17). */
    public static SinkFunction<Posicao> serving() {
        JdbcExecutionOptions l = SinkJdbc.lotes();
        return new SinkServing(new GravadorServing(SinkJdbc.conexao()), l.getBatchSize(),
                l.getBatchIntervalMs(), l.getMaxRetries(), 1000L);
    }

    /** Posição → mensagem Avro de {@code interno.posicao_contrato}. */
    public static class ParaInterno extends RichMapFunction<Posicao, MensagemKafka> {
        private static final long serialVersionUID = 1L;
        private final ClienteRegistro registro;
        private transient SerdesAvro.Codificador valor;
        private transient SerdesAvro.Codificador chave;

        public ParaInterno(ClienteRegistro registro) {
            this.registro = registro;
        }

        @Override
        public void open(OpenContext contexto) {
            SchemaRegistryClient cliente = registro.criar();
            valor = new SerdesAvro.Codificador(cliente, TOPICO_INTERNO + "-value",
                    SerdesAvro.contrato("interno", TOPICO_INTERNO + "-value"));
            chave = new SerdesAvro.Codificador(cliente, TOPICO_INTERNO + "-key",
                    SerdesAvro.contrato("interno", TOPICO_INTERNO + "-key"));
        }

        @Override
        public MensagemKafka map(Posicao p) {
            GenericData.Record r = new GenericData.Record(valor.schema());
            r.put("contrato_id", p.contratoId);
            r.put("cliente_id", p.clienteId);
            r.put("modalidade", p.modalidade);
            r.put("uf", p.uf);
            r.put("safra", p.safra);
            r.put("saldo_devedor", p.saldoDevedor);
            r.put("dias_atraso", p.diasAtraso);
            r.put("faixa_atraso", p.faixaAtraso);
            r.put("provisao_estimada", p.provisaoEstimada);
            r.put("status", p.status);
            r.put("data_referencia", (int) p.dataReferencia);
            r.put("lsn", p.lsn);
            r.put("qtd_parcelas_abertas_valor", p.qtdParcelasAbertasValor);
            r.put("commit_em", p.commitEm);
            GenericData.Record k = new GenericData.Record(chave.schema());
            k.put("contrato_id", p.contratoId);
            return new MensagemKafka(TOPICO_INTERNO, chave.codificar(k), valor.codificar(r));
        }
    }
}
