package br.creditpulse.flink.posicao;

import static org.junit.jupiter.api.Assertions.assertEquals;

import br.creditpulse.flink.comum.Evento;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** O tique sai para os contratos ativos no instante do fechamento, em qualquer ordem de chegada. */
class TiquesTest {

    private KeyedOneInputStreamOperatorTestHarness<Integer, Evento, Evento> h;

    @BeforeEach
    void abrir() throws Exception {
        h = ProcessFunctionTestHarnesses.forKeyedProcessFunction(new Tiques(), e -> 0, Types.INT);
    }

    private void enviar(String tabela, String op, long commit, Map<String, String> colunas) throws Exception {
        Evento e = new Evento();
        e.tabela = tabela;
        e.op = op;
        e.commitEm = commit;
        e.lsn = commit;
        e.colunas.putAll(colunas);
        h.processElement(new StreamRecord<>(e, commit));
    }

    private void contrato(long id, String op, long commit, String status) throws Exception {
        enviar("contrato", op, commit, Map.of("contrato_id", String.valueOf(id), "status", status));
    }

    private void fechar(String op, long commit) throws Exception {
        enviar("calendario_operacional", op, commit, Map.of("data_referencia", "2026-03-01"));
    }

    private List<String> tiques() {
        return h.extractOutputValues().stream()
                .map(t -> t.col("contrato_id") + "@" + t.commitEm).sorted().toList();
    }

    @Test
    void calendarioLidoAntesDosContratos() throws Exception {
        fechar("r", 100);
        fechar("c", 1_000);
        fechar("c", 2_000);
        contrato(1, "r", 100, "ativo");
        contrato(1, "u", 1_500, "liquidado");
        contrato(2, "c", 1_200, "ativo");
        contrato(3, "c", 2_500, "ativo");
        h.processWatermark(new Watermark(3_000));
        assertEquals(List.of("1@1000", "2@2000"), tiques());
    }

    @Test
    void osTiquesSaemAntesDoWatermarkQueOsLiberou() throws Exception {
        contrato(1, "r", 100, "ativo");
        fechar("c", 1_000);
        h.processWatermark(new Watermark(1_000));
        Object[] saida = h.getOutput().toArray();
        assertEquals(new Watermark(1_000), saida[saida.length - 1]);
        assertEquals(List.of("1@1000"), tiques());
    }

    @Test
    void fechamentoRepetidoOuAnteriorAoUltimoNaoGeraTique() throws Exception {
        contrato(1, "r", 100, "ativo");
        fechar("c", 1_000);
        fechar("c", 2_000);
        h.processWatermark(new Watermark(2_000));
        fechar("c", 1_000);
        fechar("c", 2_000);
        h.processWatermark(new Watermark(3_000));
        assertEquals(List.of("1@1000", "1@2000"), tiques());
    }

    @Test
    void versaoRepetidaNaoReabreOContrato() throws Exception {
        contrato(1, "r", 100, "ativo");
        contrato(1, "u", 500, "liquidado");
        h.processWatermark(new Watermark(600));
        contrato(1, "r", 100, "ativo");
        fechar("c", 1_000);
        h.processWatermark(new Watermark(1_000));
        assertEquals(List.of(), tiques());
    }
}
