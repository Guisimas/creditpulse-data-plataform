package br.creditpulse.flink.comum;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.LocalDate;
import java.util.UUID;

/**
 * Ids determinísticos dos eventos de domínio: UUID v5 (SHA-1) sobre um namespace fixo
 * do projeto. As regras de montagem do texto estão em flink/README.md e são as mesmas do Python.
 */
public final class Ids {

    /** uuid5(NAMESPACE_DNS, "creditpulse.flink"). */
    public static final UUID NAMESPACE = UUID.fromString("a6b58a31-3e04-5193-8bea-05dc99f151dc");

    private Ids() {}

    public static UUID v5(UUID namespace, String nome) {
        try {
            MessageDigest sha1 = MessageDigest.getInstance("SHA-1");
            ByteBuffer ns = ByteBuffer.allocate(16);
            ns.putLong(namespace.getMostSignificantBits());
            ns.putLong(namespace.getLeastSignificantBits());
            sha1.update(ns.array());
            sha1.update(nome.getBytes(StandardCharsets.UTF_8));
            byte[] hash = sha1.digest();
            hash[6] &= 0x0f;
            hash[6] |= 0x50; // versão 5
            hash[8] &= 0x3f;
            hash[8] |= (byte) 0x80; // variante RFC 4122
            ByteBuffer bb = ByteBuffer.wrap(hash, 0, 16);
            return new UUID(bb.getLong(), bb.getLong());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-1 indisponível", e);
        }
    }

    /** {@code <contrato_id>|<data_referencia>|<faixa_nova (rótulo da faixa)>}. */
    public static String eventoId(long contratoId, LocalDate dataReferencia, String faixaNova) {
        return v5(NAMESPACE, contratoId + "|" + dataReferencia + "|" + faixaNova).toString();
    }

    /** {@code <tipo>|<entidade>|<janela>}; a entidade nunca leva o CPF (flink/README.md). */
    public static String alertaId(String tipo, String entidade, String janela) {
        return v5(NAMESPACE, tipo + "|" + entidade + "|" + janela).toString();
    }
}
