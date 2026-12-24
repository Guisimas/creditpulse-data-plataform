package br.creditpulse.flink.posicao;

import br.creditpulse.flink.comum.Evento;
import br.creditpulse.flink.comum.EventoDominio;
import br.creditpulse.flink.comum.Faixas;
import br.creditpulse.flink.comum.Ids;
import br.creditpulse.flink.comum.SaidaDominio;
import java.time.LocalDate;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Eventos de domínio da faixa de atraso: a transição
 * {@code credito.contrato.faixa_atraso.v1} e o alerta FAIXA_ATRASO CRITICO. A decisão de emitir
 * (linha de base, retrato, faixa igual) fica no {@link EstadoContrato}; aqui só se monta o evento,
 * com id determinístico e a origem para a {@code dlq.dominio}.
 */
public final class Transicoes {

    private static final Logger LOG = LoggerFactory.getLogger(Transicoes.class);
    public static final String VERSAO_REGRA = "faixa-v1";

    private Transicoes() {}

    private static void origem(EventoDominio d, Evento ultimo) {
        if (ultimo != null) {
            d.origemTopico = ultimo.origemTopico;
            d.origemParticao = String.valueOf(ultimo.origemParticao);
            d.origemOffset = String.valueOf(ultimo.origemOffset);
        }
    }

    public static EventoDominio transicao(Posicao p, String anterior, Evento ultimo) {
        LocalDate ref = LocalDate.ofEpochDay(p.dataReferencia);
        String id = Ids.eventoId(p.contratoId, ref, p.faixaAtraso);
        EventoDominio d = new EventoDominio(SaidaDominio.FAIXA, id, p.contratoId)
                .campo("evento_id", id)
                .campo("contrato_id", p.contratoId)
                .campo("cliente_id", p.clienteId)
                .campo("modalidade", p.modalidade)
                .campo("uf", p.uf)
                .campo("safra", p.safra)
                .campo("faixa_anterior", Faixas.simbolo(anterior))
                .campo("faixa_nova", Faixas.simbolo(p.faixaAtraso))
                .campo("dias_atraso", p.diasAtraso)
                .campo("saldo_devedor", p.saldoDevedor)
                .campo("data_referencia", (int) p.dataReferencia)
                .campo("processado_em", p.commitEm);
        origem(d, ultimo);
        LOG.info("transicao_emitida evento_id={} contrato_id={} faixa_anterior={} faixa_nova={}",
                id, p.contratoId, anterior, p.faixaAtraso);
        return d;
    }

    public static EventoDominio alerta(Posicao p, String anterior, Evento ultimo) {
        LocalDate ref = LocalDate.ofEpochDay(p.dataReferencia);
        String id = Ids.alertaId("FAIXA_ATRASO", "contrato:" + p.contratoId, ref.toString());
        Map<String, String> metricas = new java.util.LinkedHashMap<>();
        metricas.put("dias_atraso", String.valueOf(p.diasAtraso));
        metricas.put("saldo_devedor", p.saldoDevedor.toPlainString());
        metricas.put("faixa_anterior", anterior);
        metricas.put("data_referencia", ref.toString());
        EventoDominio d = new EventoDominio(SaidaDominio.ALERTA, id, id)
                .campo("alerta_id", id)
                .campo("tipo", "FAIXA_ATRASO")
                .campo("severidade", "CRITICO")
                .campo("entidade_tipo", "contrato")
                .campo("entidade_id", String.valueOf(p.contratoId))
                .campo("descricao", "Contrato " + p.contratoId + " entrou na faixa " + p.faixaAtraso
                        + " (" + p.diasAtraso + " dias de atraso)")
                .campo("metricas", metricas)
                .campo("versao_regra", VERSAO_REGRA)
                .campo("janela_inicio", null)
                .campo("janela_fim", null)
                .campo("detectado_em", p.commitEm);
        origem(d, ultimo);
        LOG.info("alerta_emitido alerta_id={} tipo=FAIXA_ATRASO contrato_id={}", id, p.contratoId);
        return d;
    }
}
