package br.creditpulse.flink.posicao;

import br.creditpulse.flink.comum.Evento;
import br.creditpulse.flink.comum.EventoDominio;
import br.creditpulse.flink.comum.Produtos;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * Estado por contrato do job {@code posicao}.
 *
 * <ul>
 *   <li>os eventos esperam no buffer até o watermark passar o {@code commit_em} e são aplicados em
 *       ordem ({@code commit_em}, {@code lsn}, tópico, offset);
 *   <li>uma repetição é descartada: a do validador, pelo offset já aplicado por tópico e partição; a
 *       da captura, que ao retomar grava de novo com outro offset, pelo {@code lsn} da linha;
 *   <li>a posição só é recalculada depois de cada grupo de mesmo {@code commit_em} (uma transação);
 *   <li>a transição de faixa sai quando a faixa do grupo difere da última; o primeiro cálculo e o
 *       retrato só gravam a linha de base.
 * </ul>
 */
public class EstadoContrato extends KeyedBroadcastProcessFunction<Long, Evento, Referencia, Posicao> {

    private static final long serialVersionUID = 1L;

    public static final OutputTag<EventoDominio> DOMINIO = new OutputTag<>("dominio") {};
    /**
     * Posições para {@code interno.posicao_contrato}: só quando muda um campo que o {@code carteira}
     * usa (ADR 012, decisão 13). O tique diário recalcula todo contrato ativo, mas na maioria só a
     * data de referência muda; publicar todos inundava o {@code carteira} a cada fechamento.
     */
    public static final OutputTag<Posicao> INTERNO = new OutputTag<>("interno") {};
    public static final MapStateDescriptor<Long, Long> FECHAMENTOS =
            new MapStateDescriptor<>("fechamentos", Types.LONG, Types.LONG);
    public static final MapStateDescriptor<Long, HashMap<String, String>> PERCENTUAIS =
            new MapStateDescriptor<>("percentuais", Types.LONG,
                    TypeInformation.of(new TypeHint<HashMap<String, String>>() {}));
    private static final long RETRATO = -1L;
    /** Coluna do estado do contrato com o {@code lsn} da versão guardada. */
    private static final String LSN = "_lsn";

    private final FonteProvisao fonteProvisao;
    private final String faixaAlerta;
    private transient Map<String, BigDecimal> percentuaisIniciais;
    private transient Map<Integer, String> produtos;

    private transient ValueState<HashMap<String, String>> contrato;
    private transient MapState<Long, Parcela> parcelas;
    private transient ValueState<String> ultimaFaixa;
    private transient ValueState<String> ultimaInterna;
    private transient ListState<Evento> buffer;
    private transient MapState<String, Long> offsets;
    /** O único temporizador ativo do contrato: o menor commit_em no buffer (ADR 012, decisão 12). */
    private transient ValueState<Long> proximo;
    /**
     * O maior grupo ({@code commit_em}) de eventos do banco já aplicado. Um tique só recalcula se
     * for mais novo que ele, para nunca voltar a posição a um dia anterior. É gravado só quando
     * chega evento do banco, nunca pelo tique (ADR 012, decisão 13).
     */
    private transient ValueState<Long> ultimoGrupo;
    /** O maior {@code lsn} aplicado nesse grupo. */
    private transient ValueState<Long> lsnDoGrupo;
    /** Fechamentos com tique já recebido e referência ainda não (quase sempre vazio). */
    private transient ListState<Long> tiquesSemReferencia;

    public EstadoContrato(FonteProvisao fonteProvisao, String faixaAlerta) {
        this.fonteProvisao = fonteProvisao;
        this.faixaAlerta = faixaAlerta;
    }

    @Override
    public void open(OpenContext contexto) {
        percentuaisIniciais = fonteProvisao.ler();
        produtos = Produtos.carregar();
        contrato = getRuntimeContext().getState(new ValueStateDescriptor<>("contrato",
                TypeInformation.of(new TypeHint<HashMap<String, String>>() {})));
        parcelas = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("parcelas", Types.LONG, TypeInformation.of(Parcela.class)));
        ultimaFaixa = getRuntimeContext().getState(new ValueStateDescriptor<>("ultima-faixa", String.class));
        ultimaInterna = getRuntimeContext().getState(
                new ValueStateDescriptor<>("ultima-interna", String.class));
        buffer = getRuntimeContext().getListState(new ListStateDescriptor<>("buffer", Evento.class));
        offsets = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("offsets", Types.STRING, Types.LONG));
        proximo = getRuntimeContext().getState(new ValueStateDescriptor<>("proximo", Types.LONG));
        ultimoGrupo = getRuntimeContext().getState(
                new ValueStateDescriptor<>("ultimo-grupo", Types.LONG));
        lsnDoGrupo = getRuntimeContext().getState(
                new ValueStateDescriptor<>("lsn-do-grupo", Types.LONG));
        tiquesSemReferencia = getRuntimeContext().getListState(
                new ListStateDescriptor<>("tiques-sem-referencia", Types.LONG));
    }

    @Override
    public void processElement(Evento e, ReadOnlyContext ctx, Collector<Posicao> saida) throws Exception {
        if (Tiques.TABELA.equals(e.tabela)) {
            // O tique é só um temporizador no commit_em do fechamento (ADR 012, decisão 13): sem
            // buffer e sem escrita de estado. Os temporizadores ficam na heap e um repetido no
            // mesmo instante é o mesmo temporizador. Os disparos seguem a ordem dos instantes, então
            // ele recalcula depois dos eventos anteriores ao fechamento e antes dos seguintes. O que
            // chega atrasado também vale: com o fluxo parado, o watermark já passou do fechamento.
            long watermark = ctx.timerService().currentWatermark();
            if (e.commitEm <= watermark
                    && !referenciaChegou(e.commitEm, ctx.getBroadcastState(FECHAMENTOS))) {
                // Atrasado, o tique não é mais segurado pelo watermark, e a referência do fechamento
                // vem por outro caminho, que lê a provisão no banco. Sem esperar por ela, o dia se
                // perderia e a transição sairia com a data do fechamento seguinte (ADR 014).
                tiquesSemReferencia.add(e.commitEm);
                ctx.timerService().registerEventTimeTimer(watermark + 1);
                return;
            }
            ctx.timerService().registerEventTimeTimer(e.commitEm);
            return;
        }
        buffer.add(e);
        Long agendado = proximo.value();
        if (agendado == null || e.commitEm < agendado) {
            if (agendado != null) {
                ctx.timerService().deleteEventTimeTimer(agendado);
            }
            ctx.timerService().registerEventTimeTimer(e.commitEm);
            proximo.update(e.commitEm);
        }
    }

    @Override
    public void processBroadcastElement(Referencia r, Context ctx, Collector<Posicao> saida)
            throws Exception {
        BroadcastState<Long, Long> fechamentos = ctx.getBroadcastState(FECHAMENTOS);
        Long atual = fechamentos.get(r.dia);
        if (atual == null || (atual == RETRATO && !r.retrato)) {
            fechamentos.put(r.dia, r.retrato ? RETRATO : r.commitEm);
        }
        if (!r.retrato && !r.percentuais.isEmpty()) {
            ctx.getBroadcastState(PERCENTUAIS).put(r.commitEm, r.percentuais);
        }
    }

    @Override
    public void onTimer(long instante, OnTimerContext ctx, Collector<Posicao> saida) throws Exception {
        // Só o que vai até o instante do disparo, mesmo que o watermark já esteja adiante: num acúmulo
        // ele salta vários dias de uma vez, e cada fechamento precisa ver a posição do seu dia
        // (ADR 014). O Flink dispara os seguintes em ordem, no mesmo avanço.
        List<Evento> prontos = new ArrayList<>();
        List<Evento> restantes = new ArrayList<>();
        for (Evento e : buffer.get()) {
            (e.commitEm <= instante ? prontos : restantes).add(e);
        }
        agendarProximo(restantes, instante, ctx);
        if (!prontos.isEmpty()) {
            buffer.update(restantes);
            aplicarProntos(prontos, ctx, saida);
        }
        recalcularEsperados(ctx, saida);
        // Tique: recalcula no instante do fechamento. Sem mudança de faixa nem de campo do
        // carteira, nada é gravado.
        if (tiqueVale(instante, ctx)) {
            recalcular(instante, false, null, 0L, ctx, saida);
        }
    }

    /**
     * Se a referência do fechamento gravado em {@code commitEm} já passou por aqui. As referências
     * chegam na ordem do banco: uma igual ou mais nova basta, e um tique sem par não espera sempre.
     */
    private static boolean referenciaChegou(long commitEm, ReadOnlyBroadcastState<Long, Long> fechamentos)
            throws Exception {
        for (Map.Entry<Long, Long> f : fechamentos.immutableEntries()) {
            if (f.getValue() >= commitEm) {
                return true;
            }
        }
        return false;
    }

    /** Os tiques que esperavam a referência, em ordem; os que ainda esperam, no próximo watermark. */
    private void recalcularEsperados(OnTimerContext ctx, Collector<Posicao> saida) throws Exception {
        List<Long> esperando = new ArrayList<>();
        tiquesSemReferencia.get().forEach(esperando::add);
        if (esperando.isEmpty()) {
            return;
        }
        esperando.sort(Comparator.naturalOrder());
        List<Long> restantes = new ArrayList<>();
        for (long commitEm : esperando) {
            if (!referenciaChegou(commitEm, ctx.getBroadcastState(FECHAMENTOS))) {
                restantes.add(commitEm);
            } else if (tiqueVale(commitEm, ctx)) {
                recalcular(commitEm, false, null, 0L, ctx, saida);
            }
        }
        tiquesSemReferencia.update(restantes);
        if (!restantes.isEmpty()) {
            ctx.timerService().registerEventTimeTimer(ctx.timerService().currentWatermark() + 1);
        }
    }

    /**
     * O disparo vale como tique se o instante é o {@code commit_em} de um fechamento e se nenhum
     * grupo de eventos igual ou mais novo já foi aplicado. Um disparo de evento repetido nunca
     * coincide com um fechamento e não recalcula. O tique repetido não chega
     * aqui: {@link Tiques} gera os de cada fechamento uma vez.
     */
    private boolean tiqueVale(long instante, OnTimerContext ctx) throws Exception {
        Long ultimo = ultimoGrupo.value();
        if (ultimo != null && instante <= ultimo) {
            return false;
        }
        for (Map.Entry<Long, Long> f : ctx.getBroadcastState(FECHAMENTOS).immutableEntries()) {
            if (f.getValue() == instante) {
                return true;
            }
        }
        return false;
    }

    private void aplicarProntos(List<Evento> prontos, OnTimerContext ctx, Collector<Posicao> saida)
            throws Exception {
        prontos.sort(Comparator.comparingLong((Evento e) -> e.commitEm)
                .thenComparingLong(e -> e.lsn)
                .thenComparing(e -> e.origemTopico)
                .thenComparingLong(e -> e.origemOffset));
        int i = 0;
        while (i < prontos.size()) {
            long grupo = prontos.get(i).commitEm;
            boolean aplicou = false;
            boolean soRetrato = true;
            Evento ultimo = null;
            // Dentro de um grupo, a ordem dos offsets numa partição não segue o lsn: a repetição é
            // reconhecida pelo offset exato; entre grupos, pelo maior offset já aplicado.
            Map<String, Long> maiores = new HashMap<>();
            java.util.Set<String> noGrupo = new java.util.HashSet<>();
            while (i < prontos.size() && prontos.get(i).commitEm == grupo) {
                Evento e = prontos.get(i++);
                if (aplicar(e, noGrupo, maiores)) {
                    aplicou = true;
                    soRetrato &= "r".equals(e.op);
                    if (!Tiques.TABELA.equals(e.tabela)) {
                        ultimo = e;
                    }
                }
            }
            for (Map.Entry<String, Long> m : maiores.entrySet()) {
                offsets.put(m.getKey(), m.getValue());
            }
            if (aplicou) {
                // As linhas de uma transação podem chegar em dois pedaços, e um evento, depois de outro
                // mais novo. O atrasado entra no estado, mas a posição continua sendo a do grupo mais
                // novo, com o maior lsn dele: o mesmo que uma releitura em ordem daria (ADR 014).
                Long anterior = ultimoGrupo.value();
                long efetivo = anterior == null ? grupo : Math.max(grupo, anterior);
                Long guardado = lsnDoGrupo.value();
                long lsn = ultimo.lsn;
                if (guardado != null && anterior != null && anterior >= grupo) {
                    lsn = anterior == grupo ? Math.max(lsn, guardado) : guardado;
                }
                if (anterior == null || efetivo > anterior) {
                    ultimoGrupo.update(efetivo);
                }
                if (guardado == null || guardado != lsn) {
                    lsnDoGrupo.update(lsn);
                }
                recalcular(efetivo, soRetrato, ultimo, lsn, ctx, saida);
            }
        }
    }

    /** Um único temporizador ativo por contrato: o do menor commit_em que ainda espera. */
    private void agendarProximo(List<Evento> restantes, long instante, OnTimerContext ctx)
            throws Exception {
        long menor = restantes.stream().mapToLong(e -> e.commitEm).min().orElse(Long.MAX_VALUE);
        if (menor == Long.MAX_VALUE) {
            if (proximo.value() != null) {
                proximo.clear(); // no disparo de um tique o buffer costuma estar vazio: sem escrita
            }
            return;
        }
        Long agendado = proximo.value();
        if (agendado == null || agendado <= instante || menor < agendado) {
            ctx.timerService().registerEventTimeTimer(menor);
            proximo.update(menor);
        }
    }

    /** Se o estado já tem esta versão da linha, ou uma mais nova. */
    private boolean versaoVelha(Evento e) throws Exception {
        if ("contrato".equals(e.tabela)) {
            HashMap<String, String> atual = contrato.value();
            return atual != null && e.lsn <= Long.parseLong(atual.get(LSN));
        }
        if ("parcela".equals(e.tabela)) {
            Parcela atual = parcelas.get(e.longo("parcela_id"));
            return atual != null && e.lsn <= atual.lsn;
        }
        return false;
    }

    /** Aplica um evento ao estado; devolve {@code false} para uma repetição. */
    private boolean aplicar(Evento e, java.util.Set<String> noGrupo, Map<String, Long> maiores)
            throws Exception {
        if (Tiques.TABELA.equals(e.tabela)) {
            // O tique nasce no próprio job, com estado consistente após um reinício: não precisa
            // da deduplicação por offset (que existe para a entrega "pelo menos uma vez" do
            // validador). Um tique repetido só recalcula a mesma posição, sem transição nova.
            return true;
        }
        String origem = e.origemTopico + "|" + e.origemParticao;
        Long visto = offsets.get(origem);
        if ((visto != null && e.origemOffset <= visto) || !noGrupo.add(origem + "@" + e.origemOffset)) {
            return false;
        }
        maiores.merge(origem, e.origemOffset, Math::max);
        if (versaoVelha(e)) {
            return false;
        }
        switch (e.tabela) {
            case "contrato" -> {
                if (!"d".equals(e.op)) {
                    HashMap<String, String> atual = contrato.value();
                    HashMap<String, String> novo = new HashMap<>(e.colunas);
                    if (novo.get(EnriquecerCliente.UF) == null && atual != null) {
                        novo.put(EnriquecerCliente.UF, atual.get(EnriquecerCliente.UF));
                    }
                    novo.put(LSN, String.valueOf(e.lsn));
                    contrato.update(novo);
                }
            }
            case "parcela" -> {
                long id = e.longo("parcela_id");
                if ("d".equals(e.op)) {
                    parcelas.remove(id);
                } else {
                    Parcela p = new Parcela(LocalDate.parse(e.col("data_vencimento")).toEpochDay(),
                            e.col("status"), new BigDecimal(e.col("valor_parcela")),
                            new BigDecimal(e.col("valor_pago")));
                    p.lsn = e.lsn;
                    parcelas.put(id, p);
                }
            }
            default -> {
                // tique: só pede o recálculo
            }
        }
        return true;
    }

    private void recalcular(long grupo, boolean soRetrato, Evento ultimo, long lsn,
            OnTimerContext ctx, Collector<Posicao> saida) throws Exception {
        HashMap<String, String> c = contrato.value();
        if (c == null || c.get(EnriquecerCliente.UF) == null) {
            return; // parcelas antes do contrato: esperam o contrato chegar
        }
        ReadOnlyBroadcastState<Long, Long> fechamentos = ctx.getBroadcastState(FECHAMENTOS);
        Long dataReferencia = null;
        for (Map.Entry<Long, Long> f : fechamentos.immutableEntries()) {
            if (f.getValue() <= grupo && (dataReferencia == null || f.getKey() > dataReferencia)) {
                dataReferencia = f.getKey();
            }
        }
        if (dataReferencia == null) {
            // Sem calendário: a véspera do dia simulado do evento.
            dataReferencia = (long) (ultimo != null && ultimo.temDia() ? ultimo.diaSimulado - 1
                    : LocalDate.parse(c.get("data_contratacao")).toEpochDay());
        }
        List<Parcela> lista = new ArrayList<>();
        for (Parcela p : parcelas.values()) {
            lista.add(p);
        }
        Posicao p = new Posicao();
        p.contratoId = Long.parseLong(c.get("contrato_id"));
        p.clienteId = Long.parseLong(c.get("cliente_id"));
        p.modalidade = Produtos.modalidade(produtos, Integer.parseInt(c.get("produto_id")));
        p.uf = c.get(EnriquecerCliente.UF);
        p.safra = c.get("data_contratacao").substring(0, 7);
        p.saldoDevedor = new BigDecimal(c.get("saldo_devedor"));
        p.status = c.get("status");
        p.dataReferencia = dataReferencia;
        p.diasAtraso = Calculo.diasAtraso(dataReferencia, lista);
        p.faixaAtraso = Calculo.faixa(p.diasAtraso);
        p.provisaoEstimada = Calculo.provisao(p.saldoDevedor, p.faixaAtraso, percentuais(ctx, grupo));
        p.qtdParcelasAbertasValor = Calculo.abertasValor(lista);
        p.lsn = lsn;
        p.commitEm = grupo;
        saida.collect(p);
        String assinatura = assinaturaInterna(p);
        if (!assinatura.equals(ultimaInterna.value())) {
            ultimaInterna.update(assinatura);
            ctx.output(INTERNO, p);
        }

        String anterior = ultimaFaixa.value();
        if (!p.faixaAtraso.equals(anterior)) {
            ultimaFaixa.update(p.faixaAtraso);
        }
        if (anterior == null || soRetrato || anterior.equals(p.faixaAtraso)) {
            return; // linha de base, retrato ou faixa igual: nada a emitir
        }
        ctx.output(DOMINIO, Transicoes.transicao(p, anterior, ultimo));
        if (p.faixaAtraso.equals(faixaAlerta)) {
            ctx.output(DOMINIO, Transicoes.alerta(p, anterior, ultimo));
        }
    }

    /** Os campos de {@code interno.posicao_contrato} que o {@code carteira} agrega. */
    static String assinaturaInterna(Posicao p) {
        return p.clienteId + "|" + p.modalidade + "|" + p.uf + "|" + p.safra + "|"
                + p.saldoDevedor.toPlainString() + "|" + p.diasAtraso + "|" + p.faixaAtraso + "|"
                + p.provisaoEstimada.toPlainString() + "|" + p.status + "|"
                + (p.qtdParcelasAbertasValor == null ? "" : p.qtdParcelasAbertasValor.toPlainString());
    }

    private Map<String, BigDecimal> percentuais(OnTimerContext ctx, long grupo) throws Exception {
        Long melhor = null;
        HashMap<String, String> escolhido = null;
        for (Map.Entry<Long, HashMap<String, String>> e
                : ctx.getBroadcastState(PERCENTUAIS).immutableEntries()) {
            if (e.getKey() <= grupo && (melhor == null || e.getKey() > melhor)) {
                melhor = e.getKey();
                escolhido = e.getValue();
            }
        }
        if (escolhido == null) {
            return percentuaisIniciais;
        }
        Map<String, BigDecimal> m = new HashMap<>();
        escolhido.forEach((k, v) -> m.put(k, new BigDecimal(v)));
        return m;
    }
}
