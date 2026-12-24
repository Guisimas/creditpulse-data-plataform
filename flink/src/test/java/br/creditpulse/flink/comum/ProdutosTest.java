package br.creditpulse.flink.comum;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Map;
import org.junit.jupiter.api.Test;

/** O recurso produtos.csv é gerado da V004; flink/tests/test_contratos.py o confere. */
class ProdutosTest {

    @Test
    void cadaProdutoDaV004TemSuaModalidade() {
        Map<Integer, String> produtos = Produtos.carregar();
        assertEquals(Map.of(1, "consignado", 2, "pessoal", 3, "cartao"), produtos);
        assertEquals("cartao", Produtos.modalidade(produtos, 3));
    }

    @Test
    void produtoDesconhecidoEhErro() {
        assertThrows(IllegalArgumentException.class, () -> Produtos.modalidade(Produtos.carregar(), 9));
    }

    @Test
    void valuesParaOsScripts() {
        assertEquals("VALUES (CAST(1 AS INT), 'consignado'), (CAST(2 AS INT), 'pessoal'), "
                + "(CAST(3 AS INT), 'cartao')", Produtos.comoValues(Produtos.carregar()));
    }

    @Test
    void regrasDoJarTemOsParametrosDoDataModel() {
        Regras regras = Regras.deTexto("[velocity]\nlimite = 5\n[faixa]\nalerta_a_partir_de = \"mais_90\"\n");
        assertEquals(5, regras.inteiro("velocity.limite"));
        assertEquals("mais_90", regras.texto("faixa.alerta_a_partir_de"));
        Regras doJar = Regras.carregar();
        assertEquals(2, doJar.inteiro("watermark.atraso_s"));
        assertEquals(false, doJar.logico("teste_dominio.ativo"));
    }
}
