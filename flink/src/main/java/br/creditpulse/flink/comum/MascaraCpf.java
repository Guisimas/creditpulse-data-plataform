package br.creditpulse.flink.comum;

/** Máscara do CPF nos eventos de domínio e alertas: {@code ***.456.789-**}. */
public final class MascaraCpf {

    private MascaraCpf() {}

    public static String mascarar(String cpf) {
        if (cpf == null) {
            return null;
        }
        String digitos = cpf.replaceAll("\\D", "");
        if (digitos.length() != 11) {
            return "***.***.***-**";
        }
        return "***." + digitos.substring(3, 6) + "." + digitos.substring(6, 9) + "-**";
    }
}
