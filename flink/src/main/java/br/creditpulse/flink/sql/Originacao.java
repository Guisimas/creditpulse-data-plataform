package br.creditpulse.flink.sql;

import br.creditpulse.flink.comum.Bruto;
import br.creditpulse.flink.comum.DecodificarValido;
import br.creditpulse.flink.comum.EmOrdem;
import br.creditpulse.flink.comum.Evento;
import br.creditpulse.flink.comum.LeituraOrdenada;
import br.creditpulse.flink.comum.LimitesDosTopicos;
import br.creditpulse.flink.comum.Produtos;
import br.creditpulse.flink.comum.Regras;
import br.creditpulse.flink.comum.SerdesAvro.ClienteRegistro;
import br.creditpulse.flink.comum.SinksKafka;
import br.creditpulse.flink.comum.Tabelas;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.Collector;

/**
 * A tabela {@code originacao} do job {@code concentracao}: cada contrato inserido, uma vez, com a UF
 * do cliente e a modalidade, na ordem da data de contratação.
 *
 * <p>As janelas de 90 dias toleram um dia simulado de atraso. Lidas por dois tópicos e unidas por um
 * join comum, as linhas de um acúmulo (o retrato, a volta de uma queda, um replay) saíam muito mais
 * fora de ordem que isso, e a janela as descartava: a participação habitual do segmento mudava a cada
 * leitura (ADR 014).
 */
public final class Originacao {

    public static final String TABELA = "originacao";
    static final List<String> TOPICOS =
            List.of(Tabelas.topicoValido("cliente"), Tabelas.topicoValido("contrato"));
    static final TypeInformation<Row> TIPO = Types.ROW_NAMED(
            new String[] {"uf", "modalidade", "valor_principal", "op", "ts"},
            Types.STRING, Types.STRING, Types.BIG_DEC, Types.STRING, Types.LOCAL_DATE_TIME);

    private Originacao() {}

    /** Lê os tópicos e registra a tabela. */
    static void registrar(StreamTableEnvironment tEnv, StreamExecutionEnvironment env, String job,
            ClienteRegistro registro, Regras regras) {
        long atraso = Duration.ofSeconds(regras.inteiro("watermark.atraso_s")).toMillis();
        DataStream<Bruto> brutos = env.fromSource(SinksKafka.fonteBytes(job, TOPICOS),
                WatermarkStrategy.noWatermarks(), "valido.core.{cliente,contrato}").uid(job + "-fonte");
        DataStream<Evento> eventos = brutos.transform("leitura ordenada", TypeInformation.of(Evento.class),
                new LeituraOrdenada(new DecodificarValido(registro), atraso,
                        LimitesDosTopicos.kafka(job, TOPICOS))).uid(job + "-leitura");
        registrar(tEnv, eventos, job);
    }

    /** Registra a tabela sobre eventos que já têm tempo de evento ({@code commit_em}). */
    static void registrar(StreamTableEnvironment tEnv, DataStream<Evento> eventos, String job) {
        DataStream<Row> linhas = eventos.keyBy(e -> 0).process(new Montar())
                .returns(TIPO).name("originação com uf").uid(job + "-originacao");
        tEnv.createTemporaryView(TABELA, linhas, Schema.newBuilder()
                .column("uf", "STRING").column("modalidade", "STRING")
                .column("valor_principal", "DECIMAL(12, 2)").column("op", "STRING")
                .column("ts", "TIMESTAMP(3)").build());
    }

    static final class Montar extends EmOrdem<Row> {
        private static final long serialVersionUID = 1L;

        private transient Map<Integer, String> produtos;
        private transient MapState<Long, String> ufs;
        private transient MapState<Long, Boolean> vistos;
        private transient MapState<Long, ArrayList<Evento>> semCliente;

        @Override
        public void open(OpenContext contexto) throws Exception {
            super.open(contexto);
            produtos = Produtos.carregar();
            ufs = getRuntimeContext().getMapState(
                    new MapStateDescriptor<>("ufs", Types.LONG, Types.STRING));
            vistos = getRuntimeContext().getMapState(
                    new MapStateDescriptor<>("vistos", Types.LONG, Types.BOOLEAN));
            semCliente = getRuntimeContext().getMapState(new MapStateDescriptor<>("sem-cliente",
                    Types.LONG, TypeInformation.of(
                            new org.apache.flink.api.common.typeinfo.TypeHint<ArrayList<Evento>>() {})));
        }

        /** No retrato, tudo tem o mesmo instante: primeiro os clientes, depois os contratos por data. */
        @Override
        protected Comparator<Evento> desempate() {
            return Comparator.comparing((Evento e) -> !"cliente".equals(e.tabela))
                    .thenComparing(e -> "contrato".equals(e.tabela) ? e.col("data_contratacao") : "")
                    .thenComparingLong(e -> e.longo(Tabelas.pk(e.tabela)))
                    .thenComparingLong(e -> e.lsn);
        }

        @Override
        protected void aplicar(Evento e, Collector<Row> saida) throws Exception {
            if ("cliente".equals(e.tabela)) {
                long id = e.longo("cliente_id");
                if ("d".equals(e.op) || e.col("uf") == null || ufs.contains(id)) {
                    return;
                }
                ufs.put(id, e.col("uf"));
                List<Evento> parados = semCliente.get(id);
                if (parados != null) {
                    semCliente.remove(id);
                    for (Evento contrato : parados) {
                        saida.collect(linha(contrato, e.col("uf")));
                    }
                }
                return;
            }
            // A originação é a inserção (c ao vivo, r no retrato), contada uma vez.
            if (!"c".equals(e.op) && !"r".equals(e.op)) {
                return;
            }
            long id = e.longo("contrato_id");
            if (vistos.contains(id)) {
                return;
            }
            vistos.put(id, true);
            long cliente = e.longo("cliente_id");
            String uf = ufs.get(cliente);
            if (uf != null) {
                saida.collect(linha(e, uf));
                return;
            }
            ArrayList<Evento> parados = semCliente.get(cliente);
            parados = parados == null ? new ArrayList<>() : parados;
            parados.add(e);
            semCliente.put(cliente, parados);
        }

        private Row linha(Evento contrato, String uf) {
            return Row.of(uf, Produtos.modalidade(produtos, Integer.parseInt(contrato.col("produto_id"))),
                    new BigDecimal(contrato.col("valor_principal")), contrato.op,
                    LocalDate.parse(contrato.col("data_contratacao")).atStartOfDay());
        }
    }
}
