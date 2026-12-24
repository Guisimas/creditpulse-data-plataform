package br.creditpulse.flink.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import br.creditpulse.flink.comum.MensagemKafka;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;

/** O job de teste gera um alerta inválido por dia fechado ao vivo e ele vai à dlq.dominio. */
class DominioDlqSqlTest {

    private static final Clock RELOGIO = Clock.fixed(Instant.parse("2026-03-02T10:00:00Z"), ZoneOffset.UTC);

    private static SqlTeste cenario() {
        SqlTeste s = new SqlTeste();
        s.t.createTemporaryView("calendario", s.env.fromData(
                Types.ROW_NAMED(new String[] {"data_referencia", "op", "commit_em"},
                        Types.LOCAL_DATE, Types.STRING, Types.LOCAL_DATE_TIME),
                Row.of(LocalDate.of(2026, 2, 28), "r", LocalDateTime.of(2026, 3, 1, 0, 0)),
                Row.of(LocalDate.of(2026, 3, 1), "c", LocalDateTime.of(2026, 3, 1, 12, 0)),
                Row.of(LocalDate.of(2026, 3, 2), "c", LocalDateTime.of(2026, 3, 2, 12, 0))));
        s.visoes("teste_dominio", Map.of());
        return s;
    }

    @Test
    void cadaDiaFechadoAoVivoGeraUmAlertaInvalidoENenhumValido() throws Exception {
        SqlTeste s = cenario();
        assertTrue(s.mudancas("alertas_validos").isEmpty());
        List<Row> invalidos = s.mudancas("alertas_invalidos");
        assertEquals(2, invalidos.size(), "o retrato (op = r) não gera alerta");
        assertEquals("severidade fora do enum", invalidos.get(0).getField("erro"));
    }

    @Test
    void linhaInvalidaViraMensagemDaDlqDominio() throws Exception {
        Row linha = cenario().mudancas("alertas_invalidos").get(0);
        MensagemKafka m = ExecutorSql.mensagemInvalida(linha, RELOGIO);
        assertEquals("dlq.dominio", m.topico);
        assertEquals("DOMINIO", m.cabecalhos.get("dlq.regra"));
        assertEquals("severidade fora do enum", m.cabecalhos.get("dlq.erro"));
        assertEquals("n/a", m.cabecalhos.get("dlq.topico"));
        assertEquals(linha.getField("alerta_id"), new String(m.chave, StandardCharsets.UTF_8));
        String json = new String(m.valor, StandardCharsets.UTF_8);
        assertTrue(json.contains("\"severidade\":\"TESTE_INVALIDA\""), json);
        assertTrue(!json.contains("\"erro\""), "o erro vai no cabeçalho, não no evento");
    }
}
