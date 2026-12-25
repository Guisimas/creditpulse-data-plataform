package br.creditpulse.flink.comum;

import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;

/**
 * Mensagens das DLQs. Na {@code dlq.cdc} vão a chave e o
 * valor originais; na {@code dlq.dominio}, o id do evento e o evento em JSON. O {@code dlq.erro} é
 * curto e nunca leva dado pessoal.
 */
public final class Dlq {

    public static final String CDC = "dlq.cdc";
    public static final String DOMINIO = "dlq.dominio";
    public static final String DESCONHECIDO = "desconhecido";
    public static final String NAO_SE_APLICA = "n/a";
    private static final int ERRO_MAX = 200;

    private Dlq() {}

    public static MensagemKafka cdc(String topico, int particao, long offset, byte[] chave,
            byte[] valor, String regra, String erro, String contratoVersao, Clock relogio) {
        MensagemKafka m = new MensagemKafka(CDC, chave, valor);
        return cabecalhos(m, topico, String.valueOf(particao), String.valueOf(offset), regra, erro,
                contratoVersao, relogio);
    }

    public static MensagemKafka dominio(String id, byte[] json, String topico, String particao,
            String offset, String erro, String contratoVersao, Clock relogio) {
        MensagemKafka m = new MensagemKafka(DOMINIO,
                id == null ? null : id.getBytes(java.nio.charset.StandardCharsets.UTF_8), json);
        return cabecalhos(m, topico, particao, offset, "DOMINIO", erro, contratoVersao, relogio);
    }

    private static MensagemKafka cabecalhos(MensagemKafka m, String topico, String particao,
            String offset, String regra, String erro, String contratoVersao, Clock relogio) {
        return m.cabecalho("dlq.topico", topico)
                .cabecalho("dlq.particao", particao)
                .cabecalho("dlq.offset", offset)
                .cabecalho("dlq.regra", regra)
                .cabecalho("dlq.erro", higienizar(erro))
                .cabecalho("dlq.contrato_versao", contratoVersao == null ? DESCONHECIDO : contratoVersao)
                .cabecalho("dlq.horario",
                        Instant.now(relogio).truncatedTo(ChronoUnit.MILLIS).toString());
    }

    /** Mensagem curta e sem sequência de 11 dígitos (CPF) nem quebra de linha. */
    public static String higienizar(String erro) {
        if (erro == null) {
            return "";
        }
        String limpo = erro.replaceAll("\\d{11}", "<cpf>").replaceAll("[\\r\\n\\t]+", " ").trim();
        return limpo.length() > ERRO_MAX ? limpo.substring(0, ERRO_MAX) : limpo;
    }
}
