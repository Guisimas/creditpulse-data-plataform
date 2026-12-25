package br.creditpulse.flink.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Map;
import org.apache.flink.formats.avro.typeutils.AvroSchemaConverter;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.types.DataType;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * As fontes Kafka dos scripts que fixam o schema de leitura ('avro-confluent.schema') precisam
 * ter a linha exatamente igual à conversão do contrato, ou o Flink recusa a submissão do job.
 */
class FontesKafkaSqlTest {

    @ParameterizedTest
    @CsvSource({"espelho,faixa_atraso,credito.contrato.faixa_atraso.v1-value",
                "espelho,alerta,credito.alerta.v1-value"})
    void linhaDaTabelaEhAConversaoDoContrato(String job, String tabela, String subject) {
        Map<String, String> v = SqlTeste.variaveis(Map.of("KAFKA_BOOTSTRAP", "k:9092",
                "REGISTRO_SCHEMAS", "http://r:8081"));
        TableEnvironment t = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
        for (String comando : ScriptSql.comandos(ScriptSql.substituir(ExecutorSql.lerScript(job), v))) {
            if (comando.matches("(?is)\\s*CREATE\\s+TABLE\\s+" + tabela + "\\s*\\(.*")) {
                t.executeSql(comando);
            }
        }
        DataType esperado = AvroSchemaConverter.convertToDataType(
                br.creditpulse.flink.comum.SerdesAvro.contrato("dominio", subject).toString());
        DataType linha = t.from(tabela).getResolvedSchema().toPhysicalRowDataType();
        assertEquals(esperado.getLogicalType().asSerializableString(),
                linha.getLogicalType().asSerializableString());
        // O planejamento cria o formato e confere o schema como na submissão.
        t.explainSql("SELECT * FROM " + tabela);
    }
}
