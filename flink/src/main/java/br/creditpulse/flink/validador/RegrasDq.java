package br.creditpulse.flink.validador;

import br.creditpulse.flink.comum.Evento;
import br.creditpulse.flink.comum.MensagemKafka;
import java.math.BigDecimal;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * DQ-02 e DQ-03, sem estado: dinheiro nulo ou negativo e domínio fora dos
 * {@code CHECK} da V002. Remoções passam sem checagem (a linha some do destino de qualquer jeito).
 * A primeira regra reprovada define o código.
 */
public class RegrasDq extends ProcessFunction<Evento, Evento> {

    public static final OutputTag<MensagemKafka> DLQ = new OutputTag<>("dlq-regras") {};

    static final Map<String, List<String>> DINHEIRO = Map.of(
            "cliente", List.of("renda_mensal"),
            "proposta", List.of("valor_solicitado"),
            "contrato", List.of("valor_principal", "saldo_devedor"),
            "parcela", List.of("valor_parcela", "valor_pago"),
            "pagamento", List.of("valor"));

    static final Set<String> UFS = Set.of("AC", "AL", "AP", "AM", "BA", "CE", "DF", "ES", "GO",
            "MA", "MT", "MS", "MG", "PA", "PB", "PR", "PE", "PI", "RJ", "RN", "RS", "RO", "RR", "SC",
            "SP", "SE", "TO");

    /** tabela → coluna → domínio (V002). */
    static final Map<String, Map<String, Set<String>>> DOMINIOS = Map.of(
            "cliente", Map.of("uf", UFS),
            "proposta", Map.of(
                    "canal", Set.of("app", "agencia", "correspondente"),
                    "status", Set.of("em_analise", "aprovada", "recusada", "cancelada")),
            "contrato", Map.of("status", Set.of("ativo", "liquidado", "baixado_prejuizo")),
            "parcela", Map.of("status", Set.of("aberta", "vencida", "paga", "paga_atraso")),
            "pagamento", Map.of("meio", Set.of("boleto", "pix", "debito_conta", "debito_folha")));

    private final Clock relogio;
    private transient Reprovacao reprovacao;

    public RegrasDq() {
        this(Clock.systemUTC());
    }

    public RegrasDq(Clock relogio) {
        this.relogio = relogio;
    }

    @Override
    public void open(OpenContext contexto) {
        reprovacao = new Reprovacao(relogio, getRuntimeContext().getMetricGroup());
    }

    @Override
    public void processElement(Evento e, Context ctx, Collector<Evento> saida) {
        String[] falha = avaliar(e);
        if (falha == null) {
            saida.collect(e);
        } else {
            ctx.output(DLQ, reprovacao.dlq(e, falha[0], falha[1]));
        }
    }

    /** {@code null} se aprovado; senão {regra, erro}. */
    static String[] avaliar(Evento e) {
        if ("d".equals(e.op)) {
            return null;
        }
        for (String coluna : DINHEIRO.getOrDefault(e.tabela, List.of())) {
            String v = e.col(coluna);
            if (v == null) {
                return new String[] {"DQ-02", e.tabela + "." + coluna + " nulo"};
            }
            if (new BigDecimal(v).signum() < 0) {
                return new String[] {"DQ-02", e.tabela + "." + coluna + " negativo"};
            }
        }
        for (Map.Entry<String, Set<String>> d : DOMINIOS.getOrDefault(e.tabela, Map.of()).entrySet()) {
            String v = e.col(d.getKey());
            if (v == null || !d.getValue().contains(v)) {
                // O valor fora do domínio é curto e não é dado pessoal; vai truncado no erro.
                String mostrado = v == null ? "nulo" : v.length() > 20 ? v.substring(0, 20) : v;
                return new String[] {"DQ-03",
                        e.tabela + "." + d.getKey() + " fora do domínio: " + mostrado};
            }
        }
        return null;
    }
}
