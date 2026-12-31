# Métricas da carteira

Fórmulas calculadas pelos jobs `posicao` e `carteira` e gravadas no banco `serving` (fase 3), e as
medidas que o Power BI e a API mostram a partir delas (fase 4).
Todo valor em dinheiro é decimal exato (`NUMERIC` no Postgres, `BigDecimal`/`DECIMAL` no
Flink), nunca ponto flutuante.

## Por contrato (`serving.posicao_contrato`, job `posicao`)

| Métrica | Fórmula |
|---|---|
| `data_referencia` | último dia fechado do calendário operacional (`core.calendario_operacional`), nunca o relógio real |
| `dias_atraso` | `data_referencia − menor data_vencimento entre as parcelas com status vencida`, com piso 0; 0 sem parcela vencida |
| `faixa_atraso` | `em_dia` (0), `1_30`, `31_60`, `61_90`, `mais_90` (mais de 90 dias) |
| `provisao_estimada` | `saldo_devedor × percentual da faixa`, escala 2, arredondamento `HALF_EVEN` |

Os percentuais ficam em `serving.parametro_provisao` (exemplo: 0,50% / 3% / 10% / 30% / 100%).
Para mudar um percentual, basta um `UPDATE` do administrador. O job relê a tabela a cada fechamento
de dia, e o valor novo vale a partir do fechamento seguinte.

As mudanças de uma mesma transação do banco (mesmo instante de commit) são aplicadas juntas, e a
posição só é recalculada depois do grupo inteiro. Por isso um fechamento que altera milhares de
parcelas não gera estados intermediários.

## Por segmento (`serving.posicao_carteira`, job `carteira`)

Agregado por `modalidade` e `uf`, **só com contratos `ativo`**. Um contrato liquidado ou baixado sai
do agregado com todo o saldo e a provisão, e um segmento sem contrato ativo é apagado.

| Métrica | Fórmula |
|---|---|
| `qtd_contratos` | contratos ativos do segmento |
| `saldo_total` | Σ `saldo_devedor` dos ativos |
| `saldo_em_dia` … `saldo_mais_90` | Σ `saldo_devedor` por faixa; a soma das cinco é igual ao `saldo_total` |
| `over30_pct` | `(saldo_31_60 + saldo_61_90 + saldo_mais_90) / saldo_total`; 0 se o saldo for 0 |
| `over90_pct` | `saldo_mais_90 / saldo_total`; 0 se o saldo for 0 |
| `provisao_total` | Σ `provisao_estimada` dos ativos |

Os percentuais saem com 4 casas (`NUMERIC(7,4)`), e os valores agregados com 2 (`NUMERIC(14,2)`).

## Por cliente (`serving.cliente_features`, job `carteira`)

| Métrica | Fórmula |
|---|---|
| `dias_atraso_max` | maior `dias_atraso` entre os contratos ativos do cliente; 0 sem contrato ativo |
| `saldo_total` | Σ `saldo_devedor` dos contratos ativos |
| `qtd_propostas_24h` | propostas do cliente com `criado_em` nas 24 horas simuladas até a proposta mais recente (agregação por cliente, sem depender da ordem de chegada) |
| `comprometimento_renda` | Σ `valor_parcela` das parcelas `aberta` ou `vencida` dos contratos ativos ÷ `renda_mensal`; 0 se a renda for 0 |

## Conferência

`make reconciliar-serving` compara, com o simulador parado, a contagem e o saldo dos contratos
ativos por modalidade no `oltp` com a soma de `serving.posicao_carteira`, e a contagem por status
com `serving.posicao_contrato`. A diferença esperada é zero.

## Power BI e API (fase 4)

As medidas do relatório estão em `powerbi/medidas.dax`, com os mesmos nomes desta seção. O
relatório lê o `serving` em DirectQuery com o papel `powerbi_reader`; as tabelas do modelo têm o
nome da tabela do banco (`posicao_carteira`, `posicao_contrato`, `transicao_faixa`,
`parametro_provisao`) e os alertas vêm da visão `alerta_consumo` (CPF mascarado e dispositivo
abreviado). Todo percentual é ponderado pelo saldo: soma dos saldos do recorte dividida pela soma
dos saldos totais do recorte, nunca média de percentuais. Divisão por zero dá 0.

**Dia simulado corrente**: `MAX(posicao_contrato[data_referencia])`, o último dia fechado que
chegou ao `serving`. É o "hoje" do painel e da API, nunca a data do relógio.

### Página "Carteira ao vivo"

Grão da tabela: um segmento (`modalidade` × `uf`). As medidas respeitam os filtros de modalidade e
UF (segmentações e eixos dos visuais). O exemplo usa dois segmentos: pessoal/SP com saldo
R$ 3.000,00 (R$ 2.500,00 em dia, R$ 300,00 de 31 a 60 dias, R$ 200,00 com mais de 90) e
pessoal/BA com R$ 1.000,00 (R$ 900,00 em dia, R$ 100,00 com mais de 90).

| Medida | Negócio | DAX | Exemplo |
|---|---|---|---|
| Contratos ativos | contratos ativos do recorte | `SUM(posicao_carteira[qtd_contratos])` | — |
| Saldo total | saldo devedor dos contratos ativos | `SUM(posicao_carteira[saldo_total])` | R$ 4.000,00 |
| Saldo em dia | saldo dos contratos sem atraso | `SUM(posicao_carteira[saldo_em_dia])` | R$ 3.400,00 |
| Saldo 1 a 30 | saldo com 1 a 30 dias de atraso | `SUM(posicao_carteira[saldo_1_30])` | R$ 0,00 |
| Saldo 31 a 60 | saldo com 31 a 60 dias | `SUM(posicao_carteira[saldo_31_60])` | R$ 300,00 |
| Saldo 61 a 90 | saldo com 61 a 90 dias | `SUM(posicao_carteira[saldo_61_90])` | R$ 0,00 |
| Saldo mais de 90 | saldo com mais de 90 dias | `SUM(posicao_carteira[saldo_mais_90])` | R$ 300,00 |
| Over30 % | saldo com mais de 30 dias ÷ saldo total | `DIVIDE([Saldo 31 a 60] + [Saldo 61 a 90] + [Saldo mais de 90], [Saldo total], 0)` | 600 ÷ 4.000 = 15,00% |
| Over90 % | saldo com mais de 90 dias ÷ saldo total | `DIVIDE([Saldo mais de 90], [Saldo total], 0)` | 300 ÷ 4.000 = 7,50% |
| Provisão total | provisão estimada dos ativos (saldo × percentual da faixa) | `SUM(posicao_carteira[provisao_total])` | 3.400 × 0,5% + 300 × 10% + 300 × 100% = R$ 347,00 |
| Provisão % | provisão ÷ saldo total | `DIVIDE([Provisão total], [Saldo total], 0)` | 347 ÷ 4.000 = 8,68% |
| Atualizado em | último recálculo de um segmento do recorte | `MAX(posicao_carteira[atualizado_em])` | — |

O over90 por modalidade e o total da página são conferidos com a consulta de referência
`make over90-referencia` (`python -m db.consultas over90`), que faz a mesma conta em SQL:
`sum(saldo_mais_90) / sum(saldo_total)` de `serving.posicao_carteira` por modalidade e no total.

### Página "Atraso e alertas"

Transições: grão de um evento de mudança de faixa (`transicao_faixa`), só as do dia simulado
corrente. Respeitam os filtros de modalidade, UF e faixa nova. Alertas: grão de um alerta
(`alerta_consumo`); respeitam os filtros de tipo, severidade e status de envio.

| Medida | Negócio | DAX | Exemplo |
|---|---|---|---|
| Dia simulado corrente | último dia fechado no `serving` | `MAX(posicao_contrato[data_referencia])` | 02/03/2026 |
| Transições do dia | mudanças de faixa no dia simulado corrente | `VAR d = [Dia simulado corrente] RETURN CALCULATE(COUNTROWS(transicao_faixa), transicao_faixa[data_referencia] = d)` | 120 |
| Saldo das transições do dia | saldo dos contratos que mudaram de faixa no dia | idem, com `SUM(transicao_faixa[saldo_devedor])` | — |
| Entradas em mais de 90 no dia | transições do dia para `mais_90` | `CALCULATE([Transições do dia], transicao_faixa[faixa_nova] = "mais_90")` | 7 |
| Alertas | alertas no recorte | `COUNTROWS(alerta_consumo)` | 40 |
| Alertas enviados | entregues ao canal | `CALCULATE([Alertas], alerta_consumo[status_envio] = "enviado")` | 38 |
| Alertas aguardando envio | `pendente` ou `enviando` | `CALCULATE([Alertas], alerta_consumo[status_envio] IN {"pendente", "enviando"})` | 1 |
| Alertas com falha | `falhou` (reenviáveis por `make alertas-reenviar`) | `CALCULATE([Alertas], alerta_consumo[status_envio] = "falhou") + 0` | 1 |
| Alertas enviados % | enviados ÷ alertas | `DIVIDE([Alertas enviados], [Alertas], 0)` | 38 ÷ 40 = 95,00% |
| Entre os 50 alertas mais recentes | 1 para os 50 alertas mais novos do recorte, 0 para os demais; filtro da tabela de alertas (o Top N do Power BI não funciona no DirectQuery com data e hora com fuso) | `VAR atual = MAX(alerta_consumo[detectado_em]) VAR mais_novos = CALCULATE(COUNTROWS(alerta_consumo), ALLSELECTED(alerta_consumo), alerta_consumo[detectado_em] > atual) RETURN IF(NOT ISBLANK(atual) && mais_novos < 50, 1, 0)` | 1 |

As transições por faixa e os alertas por tipo e severidade são estas medidas com a faixa nova, o
tipo ou a severidade no eixo do visual.

### API (`/v1`)

A API devolve os mesmos números, como texto decimal:

| Campo | Definição |
|---|---|
| `/v1/carteira` → `totais.*` | somas das colunas de `posicao_carteira` do recorte (modalidade e UF opcionais); `over30_pct` e `over90_pct` recalculados dos saldos somados, com 4 casas, como as medidas Over30 % e Over90 % |
| `/v1/carteira` → `segmentos[]` | as linhas de `posicao_carteira` do recorte, sem recálculo |
| `/v1/clientes/{id}/risco` → `dia_referencia` | o dia simulado corrente |
| `/v1/clientes/{id}/risco` → `features` | a linha de `cliente_features` (seção "Por cliente"); `null` se ainda não calculada |
| `contratos[].pd` | a nota de PD mais recente do contrato (`pd_contrato` com a maior `data_referencia`); `null` sem nota |
| `/v1/alertas` → `itens[]` | as linhas de `alerta_consumo`, com `entidade` mascarada ou abreviada |


### PD do dia (`serving.pd_contrato`)

A tabela guarda as notas de probabilidade de inadimplência (PD) por contrato e dia de referência,
uma linha por `(contrato_id, data_referencia)`. Quem grava é a carga diária (seção "Analítico
diário"), sem mudar o contrato da API.

| Valor | Definição |
|---|---|
| PD do dia de um contrato | a linha do contrato com a maior `data_referencia`; uma nota de um dia novo passa a ser a do dia assim que é gravada |
| `pd` | probabilidade entre 0 e 1, com 6 casas, como texto decimal (`"0.083120"`) |
| `faixa_risco` | `baixo` (PD < 0,05), `medio` (0,05 ≤ PD < 0,20) ou `alto` (PD ≥ 0,20), calculada sobre o PD já arredondado; os cortes ficam em `databricks/config/carga.toml` |
| `versao_modelo` e `escorado_em` | a versão do modelo que deu a nota (`workspace.creditpulse.pd_contrato/<versão>`, do Unity Catalog) e o início da carga que a gravou |
| Sem nota | `pd: null` em `/v1/contratos/{id}` e em `contratos[]` de `/v1/clientes/{id}/risco` |

Exemplo: com notas `0.010000` em 01/03 e `0.083120` em 02/03, o contrato sai com `0.083120` e
`data_referencia` 02/03; gravada uma nota de 03/03, a resposta passa a trazer a de 03/03.

## Analítico diário (fase 6)

A carga diária (job `creditpulse-carga-diaria` no Databricks) recalcula três tabelas do `serving` a
partir do histórico do data lake, na **data de referência**: o último dia fechado do calendário
operacional que chegou ao histórico. Os dias de atraso de um contrato numa data D seguem a regra do
caminho quente: `D − vencimento da parcela mais antiga ainda não paga em D`, com piso 0. Um contrato
está na carteira em D se foi contratado até D e ainda não saiu (liquidação na data do último
pagamento; baixa no primeiro dia com mais de 180 dias de atraso).

### Curva de safra (`serving.safra_mensal`)

Grão: `(safra, modalidade, mob)`. A safra é o mês da contratação; o MOB m termina no fim do m-ésimo
mês depois dela (o MOB 0 é o fim do próprio mês). Só entram MOBs que já terminaram na data de
referência, e só safras com pelo menos 30 contratos na modalidade.

| Coluna | Fórmula |
|---|---|
| `qtd_contratos` | contratos da safra na modalidade |
| `saldo_inicial` | Σ `valor_principal` (valor contratado) |
| `overX_pct` | Σ `valor_principal` dos contratos que passaram de X dias de atraso alguma vez até o fim do MOB ÷ `saldo_inicial` × 100, com 4 casas; acumulada, nunca diminui, mesmo depois da cura |

Exemplo: 30 contratos de R$ 1.000,00 em jan/2025, 3 deles sem pagar a parcela de 10/02: o over30
vai a 10% no MOB 2 (passaram de 30 dias em 13/03), o over60 no MOB 3 e o over90 no MOB 4 (12/05).
Conferência: `make safra-conferir` recalcula o over90 por SQL no OLTP.

### Roll rate (`serving.roll_rate_mensal`)

Grão: `(mes_referencia, modalidade, faixa_origem, faixa_destino)`. A base são os contratos na
carteira no fim do mês anterior, com a faixa dessa data; o destino é a faixa no fim do mês, ou
`liquidado` ou `baixado_prejuizo` se o contrato saiu da carteira no mês.

| Coluna | Fórmula |
|---|---|
| `qtd_contratos` | contratos que foram da origem para o destino |
| `saldo` | saldo desses contratos no fim do mês anterior (parcelas não pagas) |
| `pct` | `qtd_contratos` ÷ contratos da origem × 100, com 4 casas; o maior percentual de cada origem recebe a diferença do arredondamento, para a soma dar 100,0000 |

Exemplo: 3 contratos em dia no fim de fevereiro, um em dia, um em 1_30 e um liquidado no fim de
março: 33,3333% + 33,3333% + 33,3334%. Conferência: `make roll-rate-conferir`.

### PD por contrato (`serving.pd_contrato`)

O modelo vem do alias `em_uso` no Unity Catalog (o treino só move o alias se o modelo de árvores
tiver AUC maior que a regressão logística no teste, com divisão por data). Todo contrato na carteira
na data de referência recebe uma nota, com as features calculadas nessa data: atraso máximo,
propostas no dia, comprometimento da renda e saldo total do cliente; modalidade, prazo, taxa, MOB e
dias de atraso do contrato; score, renda e região do cliente. Notas de contratos que saíram da
carteira naquela data são apagadas; as de datas anteriores ficam. Conferência: `make pd-conferir`.

### Power BI (páginas Safras, Roll rate e Risco)

As três tabelas entram em Import no relatório (mudam uma vez por dia); as medidas estão em
`powerbi/medidas.dax`. Grãos: Safras, uma linha por safra × modalidade × MOB; Roll rate, uma por
mês × modalidade × origem × destino; Risco, uma nota por contrato e data.

| Medida | Negócio | DAX | Exemplo |
|---|---|---|---|
| Valor contratado da safra | valor contratado no recorte | `SUM(safra_mensal[saldo_inicial])` | R$ 30.000,00 |
| Contratos da safra | contratos no recorte | `SUM(safra_mensal[qtd_contratos])` | 30 |
| Safra over30/60/90 % | over da curva com as modalidades somadas pelo valor contratado | `DIVIDE(SUMX(safra_mensal, safra_mensal[over90_pct] * safra_mensal[saldo_inicial]), [Valor contratado da safra], 0) / 100` | consignado 10% em R$ 30.000 e pessoal 0% em R$ 10.000: 3.000 ÷ 40.000 = 7,50% |
| Contratos rolados | contratos da origem para o destino | `SUM(roll_rate_mensal[qtd_contratos])` | 1 |
| Contratos na origem | contratos da faixa de origem, todos os destinos | `CALCULATE([Contratos rolados], REMOVEFILTERS(roll_rate_mensal), VALUES(mes_referencia), VALUES(modalidade), VALUES(faixa_origem))` | 3 |
| Roll rate % | participação do destino na origem, pela quantidade | `DIVIDE([Contratos rolados], [Contratos na origem], 0)` | 1 ÷ 3 = 33,33% |
| Saldo na origem | saldo no fim do mês anterior | `SUM(roll_rate_mensal[saldo])` | — |
| Data de referência do PD | data das notas mais recentes | `MAX(pd_contrato[data_referencia])` | 30/06/2025 |
| Contratos escorados | notas na data de referência | `CALCULATE(COUNTROWS(pd_contrato), pd_contrato[data_referencia] = d)` | 1.200 |
| PD média | média simples das notas na data | `CALCULATE(AVERAGE(pd_contrato[pd]), pd_contrato[data_referencia] = d)` | 0,0612 |
| Contratos de risco alto | notas `alto` na data | `CALCULATE([Contratos escorados], pd_contrato[faixa_risco] = "alto") + 0` | 84 |
| Risco alto % | notas `alto` ÷ notas na data | `DIVIDE([Contratos de risco alto], [Contratos escorados], 0)` | 84 ÷ 1.200 = 7,00% |

## Alertas: relay e Function (fase 4)

### Relay (`alert-relay`, Prometheus em `alert-relay:9406`)

| Série | Tipo | O que mede |
|---|---|---|
| `creditpulse_relay_alertas_lidos_total{tipo}` | contador | alertas lidos de `credito.alerta.v1`, por tipo |
| `creditpulse_relay_eventos_publicados_total{tipo_evento}` | contador | eventos aceitos pelo Event Grid (`alerta` ou `resumo`) |
| `creditpulse_relay_falhas_publicacao_total` | contador | publicações recusadas ou sem resposta (o relay tenta de novo, com espera de até 30 s) |
| `creditpulse_relay_buffer_alertas` | medidor | alertas de faixa de atraso esperando o resumo do dia |
| `creditpulse_relay_buffer_idade_segundos` | medidor | há quanto tempo o alerta mais antigo do buffer espera; acima de ~6 s, o resumo está atrasado |
| `creditpulse_relay_atraso_leitura{particao}` | medidor | último offset do tópico menos o confirmado pelo relay |

O `GET /health` do relay responde 503 quando o consumidor parou ou quando as publicações falham
há 60 s ou mais.

### API (Prometheus em `api:8000/metrics`)

| Série | Tipo | O que mede |
|---|---|---|
| `creditpulse_api_requisicao_segundos{rota,metodo,codigo}` | histograma | duração de cada requisição, pelo modelo da rota (`/v1/contratos/{contrato_id}`) |
| `creditpulse_api_requisicoes_total{rota,codigo}` | contador | requisições por código, inclusive os 401 |
| `creditpulse_api_banco_disponivel` | medidor | 1 quando o `serving` respondeu na última consulta, 0 quando não |

O p95 de uma rota numa janela é
`histogram_quantile(0.95, sum by (le) (increase(creditpulse_api_requisicao_segundos_bucket{rota="...",codigo=~"2.."}[10m])))`.

### Function (`enviar_alerta` e `varrer_envios`, logs JSON no Log Analytics)

A Function não expõe métricas ao Prometheus. Cada passo gera um log JSON (`componente`
`funcao-alertas`), sem a URL do webhook nem CPF em claro:

| Evento | Quando |
|---|---|
| `evento_recebido` | chegou um evento do Event Grid (tipo, `id`, `reenvio`) |
| `alerta_reservado` | o alerta (ou os do resumo, com `resumo_id` e `complemento`) passou a `enviando` |
| `alerta_enviado` | o canal confirmou a mensagem; traz `mensagem_id` e as tentativas |
| `alerta_falhou` | a mensagem não saiu ou o envio ficou incerto; traz o `motivo` |
| `duplicata_ignorada` | reentrega ou releitura de um alerta que já não está pendente |
| `aguardando_linha` e `linha_ausente` | o alerta ainda não está no `serving`; depois de 20 s, a invocação falha para o Event Grid entregar de novo |
| `alerta_varrido` e `varredura_concluida` | a varredura passou a `falhou` os alertas presos em `enviando` ou nunca entregues |
| `evento_invalido` e `configuracao_ausente` | evento fora do contrato ou variável de ambiente faltando |

O tempo de entrega de cada alerta é medido por `make alertas-entrega` de dois jeitos:
**envio**, de `gravado_em` (o alerta no `serving`) até `enviado_em` (a mensagem no canal), com meta
de 30 s; e **ponta a ponta**, do commit de origem até `enviado_em`, registrado sem meta (ADR 013,
decisão 9).
