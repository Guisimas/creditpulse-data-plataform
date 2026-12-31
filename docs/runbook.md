# Runbook de operação

O que fazer quando um alerta do Grafana dispara. Cada alerta aponta para uma seção daqui. O painel
"Saúde do pipeline" e os alertas ficam em `http://127.0.0.1:3000` (`make observabilidade-up`).

**Escalar** é parar de agir e chamar o responsável pelo projeto. Escale quando a ação não normaliza em
30 minutos ou quando há risco de perda: slot acima de 1 GiB ou evento perto do fim da retenção dos
tópicos (7 dias).

**Antes de agir**, veja se o disparo era esperado:

| Situação | O que dispara | Como distinguir de uma falha |
|---|---|---|
| Carga inicial (`make cdc-up`) | Lag alto | `retrato_concluido` é `false` em `make cdc-status`, e o lag só cai |
| Teste de caos (`make chaos`) | Conector parado, Job do Flink, Checkpoint atrasado, Lag alto | o comando está rodando e normaliza em até 10 min |
| Replay (`make replay`) | Lag alto, Job do Flink | o painel mostra "Replay em andamento" |
| `make injetar-falhas TAXA_PCT=...` | DLQ alta | as mensagens têm o cabeçalho `creditpulse.injecao` |

| Seção | Já foi exercitada? |
|---|---|
| [Lag alto](#lag-alto) | alerta e procedimento, em [28/12](evidencias/fase-5/alertas.md) |
| [Schema incompatível](#schema-incompativel) | do início ao fim, em [28/12](evidencias/fase-5/runbook.md) |
| [DLQ crescendo](#dlq-crescendo) | reprocessamento na fase 3; alerta em [28/12](evidencias/fase-5/alertas.md) |
| [Carga diária atrasada](#carga-diaria-atrasada) | **não testado** |
| [Regra ampla esquecida](#regra-ampla-esquecida) | **não testado** |
| [Conector parado](#conector-parado) | alerta e volta, em [28/12](evidencias/fase-5/caos.md); reinício automático, em teste |
| [Slot de replicação](#slot-de-replicacao) | remoção e retrato novo, nos testes da fase 2 |
| [Job do Flink](#job-do-flink) | queda e retomada, na fase 3 e em [28/12](evidencias/fase-5/caos.md) |
| [Replay](#replay) | por offset, data e repetido, em [28/12](evidencias/fase-5/replay.md) |
| [Identidade do CI comprometida](#identidade-do-ci-comprometida) | **não**: em 29/12 só foram conferidas as consultas e o plano do passo 5, sem aplicar |

## Lag alto

**Sintoma**: o alerta "Lag alto" dispara: um job do Flink tem 1.000 mensagens ou mais por ler há 5
minutos.

**Impacto**: a API, o relatório e os alertas mostram uma carteira atrasada. Nada se perde enquanto o
atraso couber na retenção.

**Diagnóstico**

1. `make streaming-status`: qual job atrasa, se está em `RUNNING` e quando foi o último checkpoint. O
   `atraso` mostrado ali é maior que o do painel: inclui o que chegou desde o último checkpoint (ao
   vivo, até uns 2.000 com tudo em dia). O painel só conta o que espera há mais de 1 minuto.
2. Na interface do Flink (`http://localhost:8081`), o operador com contrapressão ou ocupado em 100%.
3. No painel: vários jobs atrasados ao mesmo tempo apontam para o Postgres ou para a máquina, e não
   para um job. `docker stats` mostra se falta CPU.

**Ação**

1. Job fora de `RUNNING`: siga [Job do Flink](#job-do-flink).
2. Job em `RUNNING` e lag caindo: espere. É um acúmulo sendo consumido.
3. Lag parado ou subindo por excesso de carga: reduza a entrada. Pare o simulador (`Ctrl+C` no
   `make live`) e religue com ritmo menor (`make live RITMO=...`).
4. Lag parado sem carga: `make streaming-down` e `make streaming-up`. Os jobs retomam do savepoint.

**Confirmação**: lag abaixo de 1.000 no painel, latência p95 abaixo de 15 s e
`make reconciliar-serving` (com o simulador parado) sem diferença.

**Escalada**: 30 minutos sem queda do lag, ou mensagens com mais de 5 dias por ler.

<a id="schema-incompativel"></a>
## Schema incompatível

**Sintoma**: o alerta "Conector parado" dispara, e o motivo em `make cdc-status` traz `incompatible
with an earlier schema` ou `error code: 409`. O `monitor-saude` **não** religa a tarefa neste caso.

**Impacto**: a captura inteira para, não só a tabela que mudou. O slot passa a reter WAL no Postgres.

**Diagnóstico**

1. `make cdc-status`: o tópico citado no motivo indica a tabela.
2. `make migrate-status`: a última migração aplicada. Quase sempre é ela que mudou o tipo da coluna.
3. `make slot`: quanto WAL já está retido, e portanto quanto tempo há para agir.

**Ação**

1. Desfaça a mudança com uma **migração nova** que devolve o tipo original da coluna. Nunca edite uma
   migração já aplicada nem altere a regra de compatibilidade do registro para "passar".
2. Os eventos gravados com o tipo errado continuam no WAL e falham de novo ao religar. Por isso,
   recomece a captura: `make down`, `make up`, `make cdc-up ESPERAR=1` e `make streaming-up`. O retrato é
   refeito a partir do banco, sem perder o estado atual.
3. A mudança de tipo, se for mesmo necessária, segue a política de evolução: tópico `.v2`, escrita dupla
   e ADR ([`contracts/README.md`](../contracts/README.md)).

Remover uma coluna (`DROP COLUMN`) não para a captura: o registro aceita. Quem barra é o CI, no PR que
traz a migração junto com os contratos exportados.

**Confirmação**: `make cdc-status` com o conector e a tarefa em `RUNNING`, `make contratos-conferir` sem
divergência e `make reconciliar` sem diferença. Com o simulador parado, é normal o `contratos-conferir`
acusar `cdc.monitoramento.sonda_latencia` como "ausente no registro": a sonda só grava com ele ligado.

**Escalada**: slot perto de 1 GiB, ou se a migração de volta não puder ser aplicada.

## DLQ crescendo

**Sintoma**: o alerta "DLQ alta" dispara: mais de 0,5% dos eventos lidos nos últimos 5 minutos foram
reprovados.

**Impacto**: os eventos reprovados não entram na posição, na carteira nem nos alertas. Eles ficam
guardados na `dlq.cdc`, com os bytes originais. Os demais seguem normalmente.

**Diagnóstico**

1. O painel mostra os reprovados por regra. Uma regra só aponta para um defeito específico; várias
   juntas, para uma mudança na origem.
2. `make reprocessar-dlq REGRA=DQ-0X` lista as mensagens daquela regra, sem reenviar nada. O motivo está
   no cabeçalho `dlq.motivo`.
3. Regra DQ-06 (referência que não chegou) logo depois de um job subir sem savepoint: o validador
   perdeu a memória do que já viu. Veja [Job do Flink](#job-do-flink).

**Ação**

1. Corrija a causa na origem. Enquanto ela existir, reenviar só devolve os eventos à DLQ.
2. Se o dado precisa de correção, escreva-a num arquivo com a tabela `[colunas]`.
3. Reenvie: `make reprocessar-dlq REGRA=DQ-0X CONFIRMAR=1 [CORRECAO=arquivo.toml]`. Reenviar duas vezes
   não duplica.

**Confirmação**: percentual abaixo de 0,5% no painel, os eventos reenviados fora da DLQ e
`make reconciliar-serving` sem diferença.

**Escalada**: causa desconhecida depois de 30 minutos, ou mensagens com mais de 5 dias na DLQ.

<a id="carga-diaria-atrasada"></a>
## Carga diária atrasada

> **Não testado.** O procedimento abaixo ainda não foi exercitado com o ambiente no ar; o alerta só
> cobra a partir da data em `CARGA_DIARIA_INICIO` (`.env`).

**Sintoma**: o alerta "Carga diária atrasada" dispara: passou das 8h de Brasília e não há execução
concluída da carga de hoje em `serving.carga_diaria`. Uma execução concluída sem dia novo conta como
carga do dia.

**Impacto**: `pd_contrato`, `safra_mensal` e `roll_rate_mensal` ficam com os valores da última carga
concluída. Posição, carteira e alertas não dependem delas.

**Diagnóstico**

1. `make carga-status`: as últimas 5 execuções (estado, dia de referência e motivo da falha), os runs
   ativos dos dois jobs no Databricks, as regras `databricks-carga-*` abertas e a versão com o alias
   `em_uso`.
2. A linha "Última carga" do painel mostra o horário, o estado e os dias processados.
3. Pelo motivo:

| Motivo em `carga-status` | Causa |
|---|---|
| `sem_modelo_em_uso` | nenhum modelo promovido: a carga não grava nada sem ele |
| `execução interrompida` | a execução passou de 60 min em andamento (prazo do job ou VM reiniciada no meio) |
| `TIMEDOUT` no log do orquestrador (`~/val/carga-diaria.log`) | o job passou do prazo de 60 min e foi cancelado |
| erro de conexão com o Postgres | o firewall não abriu (credencial do firewall no `.env`) ou o servidor estava fora |
| nenhuma execução hoje | o `cron` não rodou (`crontab -l` na VM) ou `CARGA_PAUSADA=1` no `.env` |

**Ação**

1. Sem modelo em uso: `make treino-pd CONFIRMAR=1` antes (o treino não abre o firewall).
2. `make carga-diaria`. Ela fecha a regra que tiver sobrado, abre uma nova, dispara o job e fecha a
   regra no fim, inclusive com Ctrl+C. Com um run ainda ativo, ela recusa: espere ou cancele o run no
   Databricks.
3. Para recalcular um dia sem ler partição nova: dispare o job `creditpulse-carga-diaria` com
   `forcar_data_referencia=AAAA-MM-DD`; repetir o mesmo dia não muda nenhuma linha.

**Confirmação**: `make carga-status` mostra a execução de hoje como `concluida`, o horário da última
carga muda no painel e o alerta normaliza. Nenhuma regra `databricks-carga-*` aberta.

**Escalada**: duas tentativas sem sucesso, ou a mesma falha em dois dias seguidos.

<a id="regra-ampla-esquecida"></a>
## Regra ampla esquecida

**Sintoma**: o alerta "Regra ampla esquecida" dispara: o orquestrador registrou a regra
`databricks-carga-*` (de `0.0.0.0` a `255.255.255.255`) como aberta há mais de 70 min, ou registrou que
não conseguiu apagá-la (`falha_ao_fechar`, alerta na hora). Uma carga dura no máximo 60 min e a regra
fecha ao fim; aberta assim, o orquestrador morreu no meio ou o Azure recusou a exclusão.

**Impacto**: o Postgres aceita conexão de qualquer IP. Ainda exige TLS e senha, e o
`databricks_writer` só escreve nas tabelas diárias do `serving`, mas a exposição é maior que o normal.

**Diagnóstico**: `make carga-status` lista as regras abertas e os runs ativos;
`observability/.estado/firewall.json` diz qual regra, desde quando e, na falha ao fechar, o tipo do
erro; o log da carga (`firewall_nao_fechado`) traz a mensagem.

**Ação**: com nenhum run da carga ativo, `make firewall-fechar-sobra`. Com um run ativo, espere o fim
dele (prazo de 60 min) ou cancele no Databricks, e então feche.

**Confirmação**: `make carga-status` sem regra `databricks-carga-*`; o `make firewall-fechar-sobra`
registra a regra como fechada no estado e o alerta normaliza na coleta seguinte. A próxima `make carga-diaria` também fecha qualquer sobra antes de abrir.

**Escalada**: a regra volta a aparecer sem carga rodando, ou o comando falha com 403 (credencial do
firewall vencida ou sem papel).

## Conector parado

**Sintoma**: o alerta "Conector parado" dispara: o conector do Debezium ou a tarefa dele está fora de
`RUNNING`, ou o Kafka Connect não responde, há 1 minuto.

**Impacto**: nenhuma mudança do banco chega ao pipeline. Nada se perde enquanto o slot existir, mas o
WAL cresce no Postgres.

**Diagnóstico**

1. `make cdc-status`: o estado e o motivo, sem segredos.
2. `docker compose logs --tail 50 monitor-saude`: o `monitor-saude` religa sozinho uma tarefa em falha,
   com espera de 10 s a 2 min, e registra `conector_religado`. Se ele tentou várias vezes, a causa
   continua lá.

**Ação**

| O que `make cdc-status` mostra | O que fazer |
|---|---|
| `FAILED`, com erro de conexão | Confira o banco. Quando ele voltar, o `monitor-saude` religa a tarefa. Sem ele no ar: `make cdc-up` depois de `docker compose restart connect` |
| `FAILED`, com schema incompatível | [Schema incompatível](#schema-incompativel) |
| `STOPPED` ou `PAUSED` | Alguém parou: `curl -X PUT http://localhost:8083/connectors/creditpulse-cdc/resume` |
| Kafka Connect indisponível | `docker compose up -d connect` |
| conector ausente | `make cdc-up`. Se houver slot antigo, ele é removido e o retrato é refeito |

**Confirmação**: conector e tarefa em `RUNNING`, e o slot voltando a esvaziar em `make slot`.

**Escalada**: slot perto de 1 GiB, ou a mensagem "o slot sumiu: há lacuna possível".

<a id="slot-de-replicacao"></a>
## Slot de replicação

**Sintoma**: o alerta "Slot crescendo" dispara: o slot segura 768 MiB de WAL ou mais no Postgres. O log
do `monitor-slot` traz `slot_perto_do_limite` ou, acima de 1 GiB, `slot_acima_do_limite`.

**Impacto**: o WAL ocupa o disco do Postgres. Cheio, o banco para de aceitar gravações.

**Diagnóstico**: `make slot` mostra o tamanho e se o slot está em uso, e `make cdc-status`, o conector.

**Ação**

1. Conector parado ou em falha: siga [Conector parado](#conector-parado). Ele retoma de onde parou, e o
   slot esvazia.
2. Se não der para religar logo, remova o conector e o slot: `make cdc-down`, ou `make slot-remover` com o
   conector já removido. Isso abre uma lacuna nos eventos: em seguida, faça uma sessão nova
   (`make down`, `make up`, `make cdc-up ESPERAR=1`, `make streaming-up`), que refaz o retrato.

Nada remove o slot automaticamente, justamente por causa dessa lacuna.

**Confirmação**: `make slot` abaixo de 768 MiB e caindo.

**Escalada**: acima de 1 GiB.

## Job do Flink

**Sintoma**: o alerta "Job do Flink fora do ar" ou "Checkpoint atrasado" dispara: falta um dos sete
jobs, ou algum está há mais de 60 segundos sem concluir um checkpoint.

**Impacto**: as saídas daquele job param. Os eventos ficam nos tópicos e são lidos na volta.

**Diagnóstico**: `make streaming-status` mostra o estado e a causa raiz, sem senha nem host. Dado ruim
não derruba job, vai para a DLQ: uma falha aqui é de infraestrutura ou de código.

**Ação**

1. `RESTARTING`: o Flink tenta sozinho, sem limite de tentativas, com espera de 1 s a 60 s. Corrija a
   causa (banco parado, segredo vencido com `make env`) e espere a próxima tentativa.
2. TaskManager fora do ar: o Docker o religa, e os jobs voltam do último checkpoint.
3. Job ausente, com os outros rodando: `make streaming-up`. Ele só sobe o que falta.
4. **Todos** os jobs ausentes: o jobmanager reiniciou, e sem alta disponibilidade ele esquece os jobs. Não
   os suba sem savepoint: o validador esqueceria os clientes, contratos e parcelas já vistos, e os eventos
   novos deles cairiam na DLQ. Faça uma sessão nova (`make down`, `make up`, `make cdc-up ESPERAR=1`,
   `make streaming-up`).
5. Savepoint recusado depois de uma mudança de código: também sessão nova. `SEM_SAVEPOINT=1` só serve
   para jobs que não guardam o que já viram, nunca para o validador.

**Confirmação**: sete jobs em `RUNNING`, checkpoints novos e `make reconciliar-serving` sem diferença.

**Escalada**: a mesma causa depois de 30 minutos.

## Replay

**Quando usar**: o `serving` ficou errado por um defeito de cálculo já corrigido, ou foi danificado.
Um atraso se resolve esperando, não com replay.

**Impacto**: durante o replay, a API e o relatório mostram dado parcial e o envio de alertas fica
pausado. Alertas já enviados não são reenviados.

**Antes**: `make replay-ponto` guarda um estado, com o pipeline no ar. Sem nenhum ponto, o replay parte do
início da sessão.

**Passos**

1. Pare o simulador e espere os envios em aberto terminarem.
2. `make replay-pontos` mostra os pontos e o intervalo disponível em cada tópico.
3. `make replay DATA=2026-12-28T10:30:00-03:00` (ou `OFFSET=topico:particao:offset`) mostra o que seria
   feito, sem mudar nada.
4. O mesmo comando com `CONFIRMAR=1` executa.

**Se parar no meio**: não há como desfazer. O `serving` fica parcial e o envio, pausado. Rode o mesmo
comando de novo: ele recomeça sem perder a situação de envio dos alertas.

**Confirmação**: o comando termina com `concluido` e `make reconciliar-serving` não mostra diferença.

**Escalada**: duas tentativas interrompidas.

## Identidade do CI comprometida

**Quando usar**: alguém sem autorização conseguiu enviar código a uma branch deste repositório, o workflow
do CI foi alterado sem explicação, ou um valor do state apareceu num log. Nenhum alerta avisa disso.

**Impacto**: a identidade `sp-creditpulse-ci` só lê o state do ambiente, mas ele guarda as senhas dos papéis
do banco, a chave da API, a URL do webhook e as senhas dos service principals. Considere todas vazadas.

**Ação**, na máquina do operador, com `az login` e `gh auth login`:

1. Corte o acesso. O primeiro comando impede tokens novos; o segundo tira a leitura do state, também de um
   token já emitido, o que pode levar alguns minutos para valer.

   ```sh
   APP=$(az ad app list --display-name sp-creditpulse-ci --query "[0].appId" -o tsv)
   az ad sp update --id "$APP" --set accountEnabled=false
   az role assignment delete --ids $(az role assignment list --assignee "$APP" --all --query "[].id" -o tsv)
   ```

   No Git Bash, rode antes `export MSYS_NO_PATHCONV=1`. O job `plano` passa a falhar com `falha_externa`: é o
   esperado.
2. Feche a entrada: remova o acesso indevido no GitHub, troque a senha e os tokens da conta e desfaça a
   mudança no workflow.
3. Troque o webhook **mesmo com o ambiente removido**: exclua-o no Discord, crie outro e ponha a URL em
   `DISCORD_WEBHOOK_ALERTAS`, no `.env`. As outras senhas deixam de valer com o ambiente; esta não.
4. Com o ambiente no ar, troque o resto recriando-o: `make down`, `make infra-down` e `make infra-up`. Isso
   gera de novo todas as senhas do banco (inclusive `admin`, `simulador`, `debezium` e `flink`, que o `TROCAR`
   não aceita), a chave da API e as senhas dos service principals. **Apaga os dados do ambiente**, que são
   sintéticos. Depois, `make env`, `make migrate`, `make seed` e a publicação da Function
   (`make funcao-publicar`), como numa subida nova. Se só os segredos do consumo vazaram, basta a
   [troca de segredos](../README.md#5-troca-de-segredos).
5. Só com a entrada fechada, recrie a identidade e atualize o identificador no GitHub:

   ```sh
   make bootstrap                       # só conecta ao state que já existe
   export TF_VAR_subscription_id=...    # o SUBSCRIPTION_ID do .env
   terraform -chdir=infra/bootstrap apply -replace=azuread_application.ci
   az ad app list --display-name sp-creditpulse-ci --query "[0].appId" -o tsv | gh secret set AZURE_CLIENT_ID
   ```

   Confira o plano antes de aceitar: só recursos com `.ci` no nome, e nada do storage do state.

**Confirmação**: o job `plano` volta a ficar verde, com as três tentativas proibidas em `recusado`.

**Escalada**: imediata. Chame o responsável antes do passo 3, e já no 1 se ele falhar.

## Limites conhecidos

- **Jobmanager sem alta disponibilidade**: se ele cair, os jobs somem e a sessão precisa recomeçar.
- **Tópicos sem volume**: o Redpanda guarda os dados no contêiner. `make down` apaga tópicos, pontos de
  replay e checkpoints.
- **Ninguém é avisado fora do Grafana**: os alertas operacionais não vão ao Discord nem a e-mail.
- **A queda do próprio Grafana não gera aviso**: sem ele, nenhum alerta é avaliado. O sinal é o painel não
  abrir; `make observabilidade-up` o religa. O pipeline não depende dele.
- **Percentuais de provisão no replay**: são os atuais, também para os dias anteriores a uma mudança.
