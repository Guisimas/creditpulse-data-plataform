package br.creditpulse.flink.comum;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.junit.jupiter.api.Test;

class MascaraCpfTest {

    @Test
    void mascaraOsTresPrimeirosEOsDoisUltimos() {
        assertEquals("***.456.789-**", MascaraCpf.mascarar("12345678901"));
        assertEquals("***.456.789-**", new Funcoes.MascararCpfFn().eval("123.456.789-01"));
    }

    @Test
    void cpfInvalidoSaiTodoMascarado() {
        assertEquals("***.***.***-**", MascaraCpf.mascarar("123"));
        assertNull(MascaraCpf.mascarar(null));
    }

    @Test
    void erroDaDlqNuncaLevaOnzeDigitos() {
        String limpo = Dlq.higienizar("cpf 12345678901 inválido\nlinha 2");
        assertFalse(limpo.matches(".*\\d{11}.*"));
        assertFalse(limpo.contains("\n"));
    }
}
