package br.creditpulse.flink.validador;

import br.creditpulse.flink.comum.Dlq;
import br.creditpulse.flink.comum.Evento;
import br.creditpulse.flink.comum.MensagemKafka;
import java.time.Clock;
import java.util.HashMap;
import java.util.Map;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.MetricGroup;

/**
 * Roteamento de um evento reprovado para a {@code dlq.cdc}, com os bytes originais, os cabeçalhos
 * de DLQ e os {@code creditpulse.*} da origem, e o contador
 * {@code creditpulse_dq_reprovados_total{regra}}.
 */
final class Reprovacao {

    private final Clock relogio;
    private final MetricGroup grupo;
    private final Map<String, Counter> contadores = new HashMap<>();

    Reprovacao(Clock relogio, MetricGroup grupo) {
        this.relogio = relogio;
        this.grupo = grupo;
    }

    MensagemKafka dlq(Evento e, String regra, String erro) {
        contadores.computeIfAbsent(regra,
                r -> grupo.addGroup("regra", r).counter("creditpulse_dq_reprovados_total")).inc();
        MensagemKafka m = Dlq.cdc(e.origemTopico, e.origemParticao, e.origemOffset, e.chaveBruta,
                e.valorBruto, regra, erro, String.valueOf(e.contratoVersao), relogio);
        e.cabecalhos.forEach(m::cabecalho);
        return m;
    }
}
