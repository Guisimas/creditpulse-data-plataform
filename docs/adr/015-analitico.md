# ADR 015 — Caminho analítico, PD e fluxo de volta (fase 6)

- **Status**: aceito; validado na nuvem em 31/12/2026 e 01/01/2027
- **Data**: 2026-12-29

## Contexto

O histórico da captura fica em Parquet no data lake (`historico/cdc/<tabela>/data=AAAA-MM-DD/`,
container `bronze`), gravado pelo job `arquivamento`. A fase 6 calcula, num job diário do Databricks
Free Edition, a curva de safra, a migração entre faixas (roll rate) e a probabilidade de default
(PD) de cada contrato, e grava os resultados no `serving`, de onde a API e o Power BI leem. O
serverless do Databricks não lê o data lake por `abfss://`, não escreve por JDBC e não tem IP de
saída fixo (ADR 009). As decisões abaixo não decorrem diretamente dos requisitos.

## Decisões

### 1. Leitura pelo SDK do Azure e estado em Delta

A carga lista as partições pelo SDK do Azure, com um service principal só de leitura no container
`bronze` (`sp-creditpulse-analitico`), e lê no driver só as partições novas e confirmadas (com
`_SUCCESS`). Uma partição sem `_SUCCESS` para a leitura naquele dia, em todas as tabelas. Cada tabela
tem um estado atual em Delta no Unity Catalog (`workspace.creditpulse.estado_<tabela>`), atualizado
por `MERGE` pela chave: fica a versão de maior `(commit_em, lsn)`, e `op = 'd'` apaga. O retrato
repetido de cada sessão conta uma vez, porque traz a mesma chave com `commit_em` maior. Sem nenhuma
carga concluída no `serving` (sessão nova), o estado é recriado do zero.

O estado não guarda CPF, nome, identificador de dispositivo nem chave de idempotência.

O ponto de partida da carga seguinte é o último dia fechado do calendário que a carga anterior
processou. Ler de novo uma partição é inofensivo: o `MERGE` é idempotente.

### 2. Dias de atraso e saldo numa data passada

Em uma data D, uma parcela está em atraso se venceu antes de D e não foi paga até D. Os dias de atraso
do contrato são D menos o vencimento da parcela em atraso mais antiga. As faixas são as do
processamento em streaming: `em_dia` (0), `1_30`, `31_60`, `61_90` e `mais_90` (acima de 90).

O contrato está na carteira em D se foi contratado até D e ainda não saiu. A liquidação é o dia da
última parcela paga. A baixa é o primeiro dia em que o atraso passa de `dias_baixa_prejuizo` (180,
como no simulador), porque o retrato da captura não guarda o dia da baixa.

O saldo em D é a soma das parcelas não pagas até D, juros a vencer incluídos. É uma aproximação: o
OLTP não guarda o saldo devedor de cada dia.

### 3. Safra acumulada, ponderada pelo valor contratado

A safra é o mês da contratação; o MOB m termina no fim do m-ésimo mês depois dela (MOB 0 é o fim do
próprio mês). Só entram MOBs que já terminaram na data de referência. O `overX_pct` é a participação
do valor contratado dos contratos que chegaram, alguma vez até o fim do MOB, a mais de X dias de
atraso. A curva é acumulada, então nunca diminui, e "pior curva" fica bem definida. Uma safra com
menos de 30 contratos na modalidade não gera linha.

O over90 "no momento" foi descartado: a curva cairia com baixas e pagamentos.

### 4. Roll rate com os destinos de saída

A base do mês M são os contratos na carteira no fim do mês anterior, com a faixa dessa data. O
destino é a faixa no fim de M, ou `liquidado` ou `baixado_prejuizo` se o contrato saiu da carteira
em M. Com os destinos de saída, toda origem tem destino e a soma fecha 100% por construção. O
percentual é pela quantidade, com 4 casas; o maior percentual de cada origem recebe a diferença do
arredondamento, para a soma dar exatamente 100,0000.

### 5. PD: retratos mensais e divisão temporal

O histórico tem um ano e a sessão ao vivo dura cerca de 120 dias simulados. Um rótulo de 12 meses
contado só da originação deixaria pouquíssimos exemplos. Por isso cada fim de mês T com 12 meses
completos depois dele é uma data de observação, e cada contrato ativo em T (fora de `mais_90`) gera
um retrato. O rótulo é 1 se o contrato passou de 90 dias de atraso em (T, T + 12 meses]. As features
usam só dados até T.

Os retratos das datas mais antigas (cerca de 60%) vão para o treino; os das mais recentes, para o
teste. Com menos de duas datas de teste, o treino para com o aviso de sessão ao vivo curta.

### 6. Árvores do scikit-learn contra a regressão logística

A base é uma regressão logística (padronização e one-hot); o candidato é um
`HistGradientBoostingClassifier`. Os dois vêm com o ambiente serverless, sem instalar nada. O
candidato "supera" a base quando o AUC dele no teste é estritamente maior. Só então ele é registrado
no Unity Catalog (`workspace.creditpulse.pd_contrato`) e o alias `em_uso` passa a apontar para a
versão nova. AUC, Gini, Brier, erro de calibração e a curva de calibração dos dois ficam no MLflow.

### 7. Treino por comando e nota só no último dia

O treino lê o histórico inteiro do data lake para um estado Delta só dele
(`workspace.creditpulse_treino`), recriado a cada execução. A versão anterior lia o estado da carga e
criava um impasse num workspace novo: a carga só roda com um modelo em uso, e o treino dependia de uma
carga anterior. Achado na preparação da validação na nuvem, em 31/12/2026.
O treino também cria o schema do modelo (`workspace.creditpulse`) antes de ler o data lake. Na primeira
execução na nuvem ele ainda não existia, e o registro da versão falhou depois do treino inteiro.

O treino é um job separado, disparado por comando (`make treino-pd`), uma vez por sessão, depois de
pelo menos 2 h de simulador. A carga diária só escora, com a versão do alias `em_uso`; sem ela, a
carga falha antes de gravar qualquer tabela. A nota é dada só para a data de referência da carga (o
último dia simulado fechado), não para cada dia passado.

### 8. Faixa de risco por cortes fixos

`baixo` abaixo de 0,05, `medio` de 0,05 a 0,20 e `alto` a partir de 0,20 (`databricks/config/
carga.toml`). Os cortes foram mantidos depois de ver a distribuição na nuvem: 64,6% dos contratos em
`baixo`, 29,3% em `medio` e 6,1% em `alto`, com PD médio crescente (0,021, 0,089 e 0,486).

### 9. Escrita que não toca linha igual

A carga grava as três tabelas diárias numa transação só: copia as linhas para tabelas temporárias
e faz `INSERT ... ON CONFLICT DO UPDATE ... WHERE ... IS DISTINCT FROM`. Uma linha sem valor novo não
é tocada, e o horário dela (`calculado_em`, `escorado_em`) fica como estava. As notas da data de
referência que não vieram na carga são apagadas (a troca de versão do modelo substitui o dia
inteiro). Na safra e no roll rate, cada grupo recalculado (safra e modalidade até o maior MOB; mês e
modalidade) é substituído por inteiro: sem isso, uma linha que deixou de existir num recálculo
(um contrato curado que saiu de um destino) ficaria com o valor antigo, e a soma da origem
passaria de 100. Por isso o `databricks_writer` tem `DELETE` nas três tabelas diárias, mas não no
registro das execuções. As tabelas temporárias dispensam dar `CREATE` no schema ao
`databricks_writer`.

Cada execução tem uma linha em `serving.carga_diaria`: `em_andamento` no início, `concluida` na
transação dos dados ou `falhou` com o motivo. Uma linha `em_andamento` com mais de 60 min vira
`falhou` ("execução interrompida") na execução seguinte. O job é o único escritor da tabela. O
monitor passa a cobrar a carga pela execução concluída do dia, e não pelo horário da última nota:
uma carga sem dia simulado novo não grava nenhuma nota, mas conclui.

### 10. Firewall aberto pela VM às 05:00

O serverless não tem IP de saída fixo, então a carga precisa da regra de `0.0.0.0` a
`255.255.255.255` no Postgres. O orquestrador da VM (`analitico.orquestrar`, agendado no `cron` às
05:00 de Brasília) fecha qualquer regra `databricks-carga-*` que tenha sobrado, abre uma regra nova,
dispara a carga, espera com prazo de 60 min e fecha a regra num `finally`. Ele usa um service
principal próprio (`sp-creditpulse-firewall`), com um papel personalizado que só lê o servidor e
lê, cria e apaga regras de firewall. O Postgres continua exigindo TLS e a senha do
`databricks_writer`, que só escreve no `serving`.

O orquestrador grava a regra aberta e os horários em `observability/.estado/firewall.json`; o
monitor publica `creditpulse_firewall_regra_ampla_aberta` a partir dele, sem credencial do Azure.

**Exceção à reprodutibilidade pelo Terraform**: a regra é criada e apagada em tempo de execução,
fora do Terraform. Ela vive só durante a carga e é aberta de madrugada pela VM, que não tem o state
do Terraform. O servidor, o papel e o service principal são do Terraform. O `infra-down` e o
`vm-validacao-down` fecham a regra que sobrar, e o `terraform destroy` remove o servidor com ela. A
alternativa (a variável de acesso amplo temporário da fase 0) exigiria `terraform apply` na VM, com o
state e uma credencial ampla, duas vezes por carga.

### 11. Rastreio pelo `execucao_id`

Os logs do caminho analítico carregam `execucao_id` (o `run_id` do Databricks) em vez de
`evento_id`: um job batch diário não processa um evento por vez. O `execucao_id` liga o log do job, o
do orquestrador e a linha de `serving.carga_diaria`.

### 12. CI valida o bundle; o deploy é local

O CI roda os testes do pacote `analitico` e valida o `databricks/databricks.yml` contra o schema do
bundle, que não precisa de login. O deploy é por comando local (`make analitico-publicar`), porque o
Databricks Free Edition não tem identidade federada para o CI e um token de longa duração no GitHub
não é aceito. Quando houver identidade federada, o deploy pode ir para o CI.

## Consequências

- Nenhum recurso pago novo: dois service principals, um papel personalizado e o Databricks Free
  Edition.
- A regra ampla do firewall fica aberta só durante a carga e é monitorada; uma sobra dispara um
  alerta no Grafana.
- As métricas do modelo são sobre dados sintéticos, com interações que o simulador cria de propósito.

## Valores medidos

Validação de 31/12/2026 e 01/01/2027, com evidências em `docs/evidencias/fase-6/`.

**Configuração**: Postgres Flexible B1ms e data lake na região Brazil South; VM temporária
`Standard_D4s_v4` (4 vCPU, 16 GB) com a pilha inteira; Databricks Free serverless, ambiente 4.

| Medida | Valor |
|---|---|
| AUC no teste temporal: árvores e regressão logística | 0,7937 e 0,7716 |
| Gini, Brier e erro de calibração do modelo em uso | 0,5874, 0,0617 e 0,0102 |
| Retratos de treino e de teste | 7.227 e 16.898, de 2 datas cada |
| Duração do treino, com a leitura do data lake | cerca de 7 min |
| Primeira carga (125 dias) | 352 s no job; firewall aberto por 401 s |
| Repetir um dia | nenhuma linha mudou; firewall aberto por 70 s |
| Carga agendada, incremental (10 dias) | 155 s no job; firewall aberto por 220 s |
| Contratos com nota | 28.543 em 05/05/2026 e 28.617 em 15/05/2026 |
| Latência ponta a ponta em 2 h ao vivo, p95 | 8,9 s (meta: 15 s) |
| CPU média do Postgres nas 2 h | 15,7% |

A maior parte do tempo da primeira carga e do treino é a leitura dos arquivos do data lake no driver.

**Teste do agendamento às 00:05.** O horário do projeto continua 05:00. Na validação, o responsável pelo projeto
decidiu não esperar a madrugada, e o `cron` foi criado para 00:05. A carga terminou às 00:08, antes das 8h do dia
real. Uma execução às 05:00 em si não foi observada.

**Tentativas que falharam**

1. O treino dependia do estado de uma carga, e a carga, de um modelo em uso (decisão 7). Corrigido antes de
   criar o ambiente.
2. O registro do modelo falhou porque o schema dele não existia (decisão 7). Corrigido, e o treino, repetido.
3. O serverless repetia a tarefa que falhava, apesar de `max_retries: 0`. Os jobs agora desligam a otimização
   automática (`disable_auto_optimization`).
4. `databricks bundle deploy` usa o perfil salvo em `~/.databrickscfg` mesmo com o token no ambiente; com o
   login desse perfil vencido, ele falha. Contorno: `DATABRICKS_CONFIG_FILE` apontando para um arquivo vazio.

**Limitações**

- Os dados são sintéticos, e o teste temporal tem só duas datas de observação: o AUC mostra que o caminho
  funciona, não o desempenho numa carteira real.
- Com a VM desligada não há carga agendada: o `cron` vive nela.
