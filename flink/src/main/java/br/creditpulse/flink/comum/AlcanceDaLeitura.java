package br.creditpulse.flink.comum;

import java.util.HashMap;
import java.util.Map;

/**
 * Até onde vai o watermark enquanto um job recupera o que ficou acumulado nos tópicos.
 *
 * <p>Ao vivo, o maior {@code commit_em} já lido serve de referência para todos os tópicos, porque eles
 * andam juntos. Com acúmulo (a volta de uma queda, um replay), não: o calendário, pequeno, é lido
 * inteiro num instante, enquanto as parcelas ainda estão no começo. Pelo maior {@code commit_em}, tudo
 * o que faltava ler já seria atrasado e seria aplicado fora de ordem. Por isso, até cada partição
 * chegar ao fim que tinha na subida do job, quem manda é a partição mais atrasada (ADR 014).
 *
 * <p>Depois disso não há custo nenhum: segue a regra de sempre ({@link AvancoOcioso}).
 */
public final class AlcanceDaLeitura {

    private final long atraso;
    /** Partição → último offset que existia na subida, só das que ainda não chegaram lá. */
    private final Map<String, Long> faltando = new HashMap<>();
    private final Map<String, Long> maximos = new HashMap<>();

    /**
     * @param posicoes último offset lido de cada partição (vazio para quem nunca leu)
     * @param limites partição → {primeiro offset disponível, próximo offset a ser gravado}
     */
    public AlcanceDaLeitura(long atrasoMs, Map<String, Long> posicoes, Map<String, long[]> limites) {
        this.atraso = atrasoMs;
        limites.forEach((particao, limite) -> {
            long proximo = Math.max(posicoes.getOrDefault(particao, -1L) + 1, limite[0]);
            if (proximo < limite[1]) {
                faltando.put(particao, limite[1] - 1);
            }
        });
    }

    public boolean emDia() {
        return faltando.isEmpty();
    }

    public int particoesFaltando() {
        return faltando.size();
    }

    /** Uma mensagem lida; {@code instante} é nulo se ela não tem evento. */
    public void leu(String particao, long offset, Long instante) {
        Long fim = faltando.get(particao);
        if (fim == null) {
            return;
        }
        if (instante != null) {
            maximos.merge(particao, instante, Math::max);
        }
        if (offset >= fim) {
            faltando.remove(particao);
            maximos.remove(particao);
        }
    }

    /** Watermark permitido com partições faltando; {@code Long.MIN_VALUE} se ainda não há um. */
    public long watermark() {
        long menor = Long.MAX_VALUE;
        for (String particao : faltando.keySet()) {
            Long maximo = maximos.get(particao);
            if (maximo == null) {
                return Long.MIN_VALUE;
            }
            menor = Math.min(menor, maximo);
        }
        return menor == Long.MAX_VALUE ? Long.MIN_VALUE : menor - atraso - 1;
    }

    /** Desiste de esperar: tudo volta a seguir a regra do fluxo ao vivo. */
    public void desistir() {
        faltando.clear();
        maximos.clear();
    }
}
