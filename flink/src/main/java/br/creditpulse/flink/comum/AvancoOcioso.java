package br.creditpulse.flink.comum;

import java.io.Serializable;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;

/**
 * Watermark com atraso fixo que avança mesmo sem eventos.
 *
 * <p>O tempo de evento é o {@code commit_em} (relógio do banco), que anda junto com o relógio real.
 * Com o fluxo parado, o watermark ficaria em {@code máximo - atraso} para sempre e os eventos mais
 * recentes nunca seriam liberados: o retrato inteiro chega com o mesmo instante, e o fim de cada
 * rajada ao vivo também ficaria preso. O {@code withIdleness} do Flink não resolve, porque só marca
 * a fonte como ociosa, sem avançar o watermark.
 *
 * <p>Depois de {@code ociosidade} sem eventos, o watermark passa a seguir o relógio:
 * {@code agora - ociosidade}. Como o {@code commit_em} é o relógio do banco e a captura leva bem
 * menos que a ociosidade, um evento que ainda vá chegar tem {@code commit_em} acima disso. Um evento
 * que chegue atrasado continua sendo processado; só deixa de ser esperado. O relógio aqui é
 * mecanismo de progresso, nunca regra de negócio (o dia simulado vem só do calendário).
 *
 * <p>A âncora é o relógio, não o último evento ({@code máximo + parado - ociosidade}, a regra
 * anterior): depois de ler um backlog antigo (o retrato, ou a volta de uma parada), aquela regra
 * deixava o watermark atrasado pela idade do backlog, e cada evento ao vivo esperava esse atraso
 * inteiro (minutos) para sair do validador e da posição (ADR 012, decisão 12).
 *
 * <p>O gerador não vai para o checkpoint: depois de um reinício, uma subtarefa sem evento novo
 * passa {@code ociosidade} sem nada e cai na mesma regra. Ela não é marcada ociosa
 * ({@code markIdle}): quando todas as entradas de um operador ficam ociosas, o Flink para de
 * avançar o watermark dele. Era o que acontecia depois de um reinício sem tráfego novo (o retrato já
 * lido, o simulador parado): os eventos restaurados no estado do {@code DiaSimulado} esperavam para
 * sempre (ADR 012, decisão 12).
 */
public final class AvancoOcioso<T> implements WatermarkGenerator<T>, Serializable {

    private static final long serialVersionUID = 1L;

    /** Relógio de processamento (substituível nos testes). */
    public interface Relogio extends Serializable {
        long agora();
    }

    private final long atraso;
    private final long ociosidade;
    private final Relogio relogio;
    private long maximo = Long.MIN_VALUE;
    private long ultimoEvento = -1;
    private long emitido = Long.MIN_VALUE;
    private long nascido = -1;

    public AvancoOcioso(long atrasoMs, long ociosidadeMs, Relogio relogio) {
        this.atraso = atrasoMs;
        this.ociosidade = ociosidadeMs;
        this.relogio = relogio;
    }

    @Override
    public void onEvent(T evento, long instante, WatermarkOutput saida) {
        maximo = Math.max(maximo, instante);
        ultimoEvento = relogio.agora();
    }

    @Override
    public void onPeriodicEmit(WatermarkOutput saida) {
        long agora = relogio.agora();
        if (nascido < 0) {
            nascido = agora;
        }
        // Sem evento desde o (re)início, conta a partir do nascimento do gerador.
        long parado = agora - (ultimoEvento < 0 ? nascido : ultimoEvento);
        long candidato = ultimoEvento < 0 ? Long.MIN_VALUE : maximo - atraso - 1;
        if (parado >= ociosidade) {
            candidato = Math.max(candidato, agora - ociosidade);
        }
        if (candidato == Long.MIN_VALUE) {
            return; // logo depois do (re)início: espera os primeiros eventos
        }
        if (candidato > emitido) {
            emitido = candidato;
            saida.emitWatermark(new Watermark(candidato));
        }
    }
}
