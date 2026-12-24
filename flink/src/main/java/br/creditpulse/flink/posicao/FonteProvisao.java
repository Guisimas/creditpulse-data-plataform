package br.creditpulse.flink.posicao;

import br.creditpulse.flink.comum.SinkJdbc;
import java.io.Serializable;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashMap;
import java.util.Map;

/** Percentuais de provisão por faixa; lidos de {@code serving.parametro_provisao}. */
@FunctionalInterface
public interface FonteProvisao extends Serializable {

    Map<String, BigDecimal> ler();

    /** Leitura pelo {@code flink_writer} (só SELECT nessa tabela). */
    static FonteProvisao jdbc() {
        return () -> {
            try (Connection c = DriverManager.getConnection(SinkJdbc.url(), SinkJdbc.usuario(),
                    SinkJdbc.senha());
                    Statement s = c.createStatement();
                    ResultSet r = s.executeQuery(
                            "SELECT faixa, percentual FROM serving.parametro_provisao")) {
                Map<String, BigDecimal> m = new HashMap<>();
                while (r.next()) {
                    m.put(r.getString(1), r.getBigDecimal(2));
                }
                return m;
            } catch (SQLException e) {
                throw new IllegalStateException("não foi possível ler serving.parametro_provisao: "
                        + e.getSQLState(), e);
            }
        };
    }

    static FonteProvisao fixa(Map<String, BigDecimal> percentuais) {
        HashMap<String, BigDecimal> copia = new HashMap<>(percentuais);
        return () -> copia;
    }
}
