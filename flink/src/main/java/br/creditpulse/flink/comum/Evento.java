package br.creditpulse.flink.comum;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

/**
 * Uma linha de uma tabela do core já decodificada. As colunas ficam em texto, com uma
 * representação única para cada tipo: decimal em texto plano
 * ({@code 1234.50}), data ISO ({@code 2026-03-01}), instante em milissegundos desde a época, UUID e
 * texto como vieram. {@link ConversorValido} faz a ida e a volta para o Avro validado.
 */
public class Evento implements Serializable {

    private static final long serialVersionUID = 1L;

    public String tabela;
    public String op;
    public long lsn;
    public Long txId;
    public long commitEm;
    /** Dia simulado em dias desde a época; {@code Integer.MIN_VALUE} enquanto não atribuído. */
    public int diaSimulado = Integer.MIN_VALUE;
    public String origemTopico;
    public int origemParticao;
    public long origemOffset;
    public int contratoVersao;
    public HashMap<String, String> colunas = new HashMap<>();
    /** Bytes originais da mensagem de captura (para a DLQ e o reprocessamento). */
    public byte[] chaveBruta;
    public byte[] valorBruto;
    /** Cabeçalhos {@code creditpulse.*} da mensagem de origem (injeção e reprocessamento). */
    public HashMap<String, String> cabecalhos = new HashMap<>();

    public Evento() {}

    public String col(String nome) {
        return colunas.get(nome);
    }

    public long longo(String nome) {
        return Long.parseLong(colunas.get(nome));
    }

    public boolean temDia() {
        return diaSimulado != Integer.MIN_VALUE;
    }

    public Evento copia() {
        Evento e = new Evento();
        e.tabela = tabela;
        e.op = op;
        e.lsn = lsn;
        e.txId = txId;
        e.commitEm = commitEm;
        e.diaSimulado = diaSimulado;
        e.origemTopico = origemTopico;
        e.origemParticao = origemParticao;
        e.origemOffset = origemOffset;
        e.contratoVersao = contratoVersao;
        e.colunas = new HashMap<>(colunas);
        e.chaveBruta = chaveBruta;
        e.valorBruto = valorBruto;
        e.cabecalhos = new HashMap<>(cabecalhos);
        return e;
    }

    /** Chave de negócio: {@code tabela|<pk>} (a pk é a primeira coluna da tabela). */
    public String chaveNegocio() {
        return tabela + "|" + colunas.get(Tabelas.pk(tabela));
    }

    @Override
    public String toString() {
        return "Evento{" + tabela + " op=" + op + " lsn=" + lsn + " commitEm=" + commitEm
                + " dia=" + diaSimulado + " " + origemTopico + "/" + origemParticao + "@" + origemOffset
                + " colunas=" + new java.util.TreeMap<>(colunas) + "}";
    }

    public static Map<String, String> mapa(String... pares) {
        Map<String, String> m = new HashMap<>();
        for (int i = 0; i + 1 < pares.length; i += 2) {
            m.put(pares[i], pares[i + 1]);
        }
        return m;
    }
}
