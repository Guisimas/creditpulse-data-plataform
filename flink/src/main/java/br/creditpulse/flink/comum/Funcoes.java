package br.creditpulse.flink.comum;

import java.time.LocalDate;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.functions.ScalarFunction;

/**
 * Funções registradas nos jobs SQL. Usam as mesmas
 * classes dos jobs Java, para que SQL e Java gerem os mesmos ids, máscaras e faixas.
 */
public final class Funcoes {

    private Funcoes() {}

    public static void registrar(TableEnvironment tEnv) {
        tEnv.createTemporarySystemFunction("evento_id", EventoIdFn.class);
        tEnv.createTemporarySystemFunction("alerta_id", AlertaIdFn.class);
        tEnv.createTemporarySystemFunction("mascarar_cpf", MascararCpfFn.class);
        tEnv.createTemporarySystemFunction("faixa_de", FaixaDeFn.class);
        tEnv.createTemporarySystemFunction("json_texto", JsonTextoFn.class);
        tEnv.createTemporarySystemFunction("propostas_24h", PropostasRecentesFn.class);
    }

    /** {@code json_texto(MAP<STRING, STRING>) → STRING}: as métricas do alerta para o JSONB. */
    public static class JsonTextoFn extends ScalarFunction {
        public String eval(@org.apache.flink.table.annotation.DataTypeHint("MAP<STRING, STRING>")
                java.util.Map<String, String> mapa) {
            if (mapa == null) {
                return null;
            }
            return new String(ConversorDominio.json(new java.util.TreeMap<>(mapa)),
                    java.nio.charset.StandardCharsets.UTF_8);
        }
    }

    /** {@code evento_id(contrato_id BIGINT, data DATE, faixa STRING) → STRING}. */
    public static class EventoIdFn extends ScalarFunction {
        public String eval(Long contratoId, LocalDate data, String faixa) {
            if (contratoId == null || data == null || faixa == null) {
                return null;
            }
            return Ids.eventoId(contratoId, data, Faixas.rotulo(faixa));
        }
    }

    /** {@code alerta_id(tipo STRING, entidade STRING, janela STRING) → STRING}. */
    public static class AlertaIdFn extends ScalarFunction {
        public String eval(String tipo, String entidade, String janela) {
            if (tipo == null || entidade == null || janela == null) {
                return null;
            }
            return Ids.alertaId(tipo, entidade, janela);
        }
    }

    /** {@code mascarar_cpf(cpf STRING) → STRING} ({@code ***.456.789-**}). */
    public static class MascararCpfFn extends ScalarFunction {
        public String eval(String cpf) {
            return MascaraCpf.mascarar(cpf);
        }
    }

    /**
     * {@code faixa_de(dias INT) → STRING} (rótulo da faixa) e {@code faixa_de(simbolo STRING) → STRING}
     * (símbolo Avro do contrato de domínio → rótulo da faixa, usado pelo espelho).
     */
    public static class FaixaDeFn extends ScalarFunction {
        public String eval(Integer dias) {
            return dias == null ? null : Faixas.faixaDe(dias);
        }

        public String eval(String simbolo) {
            return simbolo == null ? null : Faixas.rotulo(simbolo);
        }
    }
}
