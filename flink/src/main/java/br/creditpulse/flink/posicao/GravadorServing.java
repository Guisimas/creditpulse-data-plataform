package br.creditpulse.flink.posicao;

import java.sql.Connection;
import java.sql.Date;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.LocalDate;
import java.util.List;
import java.util.StringJoiner;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;

/**
 * Grava um lote de posições em {@code serving.posicao_contrato} num único INSERT de várias linhas
 * com ON CONFLICT (ADR 012, decisão 17). Com autocommit, cada lote é uma transação. Numa falha, a
 * conexão é descartada e a próxima tentativa abre outra.
 */
public class GravadorServing implements SinkServing.Gravador {

    private static final long serialVersionUID = 1L;

    static final String COLUNAS = "contrato_id, cliente_id, modalidade, uf, safra, saldo_devedor, "
            + "dias_atraso, faixa_atraso, provisao_estimada, status, data_referencia, lsn";
    static final int POR_LINHA = 12;
    static final String CONFLITO = " ON CONFLICT (contrato_id) DO UPDATE SET cliente_id = EXCLUDED.cliente_id, "
            + "modalidade = EXCLUDED.modalidade, uf = EXCLUDED.uf, safra = EXCLUDED.safra, "
            + "saldo_devedor = EXCLUDED.saldo_devedor, dias_atraso = EXCLUDED.dias_atraso, "
            + "faixa_atraso = EXCLUDED.faixa_atraso, provisao_estimada = EXCLUDED.provisao_estimada, "
            + "status = EXCLUDED.status, data_referencia = EXCLUDED.data_referencia, lsn = EXCLUDED.lsn";

    private final JdbcConnectionOptions opcoes;
    private transient Connection conexao;

    public GravadorServing(JdbcConnectionOptions opcoes) {
        this.opcoes = opcoes;
    }

    /** Sem {@code atualizado_em}: quem preenche é o banco. */
    static String comando(int linhas) {
        StringJoiner valores = new StringJoiner(", ");
        String linha = "(" + "?, ".repeat(POR_LINHA - 1) + "?)";
        for (int i = 0; i < linhas; i++) {
            valores.add(linha);
        }
        return "INSERT INTO serving.posicao_contrato (" + COLUNAS + ") VALUES " + valores + CONFLITO;
    }

    /** Os parâmetros da linha {@code linha} (a partir de 0) do comando. */
    static void preencher(PreparedStatement ps, int linha, Posicao p) throws SQLException {
        int b = linha * POR_LINHA;
        ps.setLong(b + 1, p.contratoId);
        ps.setLong(b + 2, p.clienteId);
        ps.setString(b + 3, p.modalidade);
        ps.setString(b + 4, p.uf);
        ps.setString(b + 5, p.safra);
        ps.setBigDecimal(b + 6, p.saldoDevedor);
        ps.setInt(b + 7, p.diasAtraso);
        ps.setString(b + 8, p.faixaAtraso);
        ps.setBigDecimal(b + 9, p.provisaoEstimada);
        ps.setString(b + 10, p.status);
        ps.setDate(b + 11, Date.valueOf(LocalDate.ofEpochDay(p.dataReferencia)));
        ps.setLong(b + 12, p.lsn);
    }

    @Override
    public void abrir() throws Exception {
        Class.forName(opcoes.getDriverName());
        conectar();
    }

    private void conectar() throws SQLException {
        conexao = DriverManager.getConnection(opcoes.getDbURL(), opcoes.getUsername().orElse(null),
                opcoes.getPassword().orElse(null));
        conexao.setAutoCommit(true);
    }

    @Override
    public void gravar(List<Posicao> lote) throws SQLException {
        try {
            if (conexao == null || conexao.isClosed()) {
                conectar();
            }
            try (PreparedStatement ps = conexao.prepareStatement(comando(lote.size()))) {
                for (int i = 0; i < lote.size(); i++) {
                    preencher(ps, i, lote.get(i));
                }
                ps.executeUpdate();
            }
        } catch (SQLException e) {
            fechar();
            throw e;
        }
    }

    @Override
    public void fechar() {
        if (conexao != null) {
            try {
                conexao.close();
            } catch (SQLException e) {
                // a conexão já caiu; a próxima tentativa abre outra
            }
            conexao = null;
        }
    }
}
