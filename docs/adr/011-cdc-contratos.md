# ADR 011 — CDC e contratos (fase 2)

- **Status**: proposto. Vira aceito quando as validações na nuvem estiverem registradas em
  `docs/evidencias/fase-2/`.
- **Data**: 2026-12-12

## Contexto

A fase 2 liga o banco `oltp` ao Redpanda pelo Debezium e põe os contratos Avro de todo evento sob
checagem no CI. As decisões abaixo são as que não decorrem diretamente do PRD e que uma fase
futura precisa conhecer para não desfazê-las por engano.

## Decisões

### 1. Senha do conector por config provider, nunca pela API

`connect/creditpulse-cdc.json` referencia `${env:PG_HOST}` e `${env:PG_DEBEZIUM_SENHA}`. O worker
do Kafka Connect resolve os valores com o `EnvVarConfigProvider` (KIP-887), com uma allowlist só
dessas duas variáveis, e o compose entrega ao contêiner só elas.

A fase 0 substituía a senha no Python e a mandava em texto pela API REST, o que a gravava no
tópico interno `_connect_configs`. Agora a API devolve o marcador, não a senha.

### 2. Política de sessão: o slot não sobrevive ao `make down`

O `make down` remove o conector e o slot `creditpulse_slot`, com o papel `debezium` (o
administrador do Azure não tem `REPLICATION`), antes de derrubar a stack. O Redpanda não tem
volume, então tópicos, posições e registro de schemas somem junto. A subida seguinte refaz o
retrato inicial completo.

Um slot que sobrou de uma sessão anterior (inativo e sem conector) é removido no `make cdc-up`. Um
conector registrado sem slot faz o `cdc-up` parar com instrução, porque o Debezium abriria uma
lacuna silenciosa.

Alternativas recusadas na clarificação da spec: manter slot e tópicos entre sessões, e desligar
drenado mantendo os tópicos. A escolhida nunca deixa o banco retendo WAL com a stack desligada e
nunca abre lacuna, ao custo de alguns minutos de retrato por sessão. Os consumidores da fase 3 em
diante precisam aceitar recomeçar do zero a cada subida; o histórico permanente fica no data
lake.

### 3. Sonda de latência com um relógio só, gravada pelo papel `simulador`

O horário do commit vem do relógio do Azure e o da chegada ao tópico, do relógio da máquina; a
diferença entre os dois invalidaria a meta de p95 < 1 s. Por isso a latência é medida por uma
sonda:

- `python -m connect.latencia` grava linhas em `monitoramento.sonda_latencia` (V007);
- lê o tópico `cdc.monitoramento.sonda_latencia` no mesmo processo;
- usa o mesmo relógio monotônico nas duas pontas.

O valor inclui a ida ao banco, então superestima a latência real.

A sonda usa o papel `simulador`, que ganhou só `INSERT` nessa tabela. Um papel próprio traria mais
um segredo no cofre e no Terraform para uma tabela sem dado de negócio.

### 4. Batimento grava no próprio banco; `debezium` escreve numa única tabela

No Azure, outros bancos e a manutenção do servidor geram WAL que não pertence às tabelas
capturadas. Sem uma escrita no próprio banco, o slot não tem o que confirmar e retém esse WAL (a
fase 0 chegou a 3,1 GB numa noite).

O conector roda `heartbeat.action.query` a cada 10 s, com um upsert em `monitoramento.batimento`.
A tabela está na publicação, mas fora do `table.include.list`, então não gera tópico. O papel
`debezium` ganhou `INSERT`/`UPDATE` só nessa tabela de uma linha. É um desvio mínimo do "só
replicação e leitura do `core`" do princípio VII, justificado no plano e emendado no FR-003 da
spec.

O teste de integração `test_batimento_avanca_o_slot_com_wal_de_outro_banco` reproduz a condição do
Azure, com escrita contínua num segundo banco do mesmo servidor. Se ele mostrar que a tabela
filtrada não basta, o plano B é incluí-la no `table.include.list`, com tópico próprio de 1
partição e retenção de 1 dia.

### 5. Monitor do slot como serviço novo (`monitor-slot`, imagem `creditpulse/ops`)

O aviso de slot cheio precisa existir também quando o conector está parado, então não pode viver
dentro dele nem do `cdc-up`. O serviço `monitor-slot`:

- mede o slot a cada 30 s com o papel `debezium`;
- expõe `/metrics` (Prometheus) e `/health` na porta 9405;
- registra `slot_perto_do_limite` a partir de 768 MiB e `slot_acima_do_limite` acima de 1 GiB.

Ele não remove o slot, porque isso trocaria um risco de disco por perda silenciosa; o procedimento
manual está no README.

A imagem `creditpulse/ops` (`docker/ops/Dockerfile`) segue o molde da imagem do simulador e só
roda esse serviço. Dependências Python novas: `fastavro` (validação dos `.avsc`) e
`prometheus-client` (métricas do monitor). O painel e as regras de alerta no Grafana são da
fase 5.

### 6. Flink no perfil `streaming` e memória da stack

Com o `monitor-slot` (128 MB) e o simulador ligados, a soma dos limites de memória chegaria a
~7,9 GiB, no teto do princípio IX. O Flink só é usado a partir da fase 3, então o `jobmanager` e o
`taskmanager` passaram para o perfil `streaming` do compose. A soma da fase 2 fica em ~4,4 GiB.

A verificação V4 da fase 0 (`make spike-v4`) mediu a stack completa; para reproduzi-la, suba com
`docker compose --profile streaming up -d`.

### 7. Símbolos de enum das faixas de atraso

O Avro não aceita símbolo de enum que comece com dígito. As faixas do PRD
(`em_dia, 1_30, 31_60, 61_90, mais_90`) viraram `em_dia, atraso_1_30, atraso_31_60, atraso_61_90,
mais_90` no contrato `credito.contrato.faixa_atraso.v1`. O mapeamento está no `doc` do enum, e o
serving da fase 3 pode guardar os rótulos do PRD.

O enum se chama `Faixa`, porque `FaixaAtraso` é o nome do registro do evento. Os demais enums
mantêm os valores do PRD, que já são símbolos válidos.

### 8. Contratos de captura exportados do registro

Os `.avsc` de captura são exatamente os que o Debezium gera (com `connect.name`, o registro
`Source` etc.). Escrevê-los à mão faria com que divergissem no primeiro upgrade. Por isso eles são
exportados do registro (`make contratos-exportar`) e conferidos contra ele
(`make contratos-conferir`). Os de domínio são escritos à mão.

A checagem do CI registra, num registro descartável, todas as versões que cada arquivo alterado
teve na história da branch base, para que o `BACKWARD_TRANSITIVE` dos domínios seja de fato
transitivo.

### 9. `--ate` no executor de migrações

O teste de aceite da migração controlada (V008, `core.proposta.versao_politica`) é a primeira
aplicação dela com a captura ligada. `make migrate ATE=7` permite preparar o ambiente sem a V008,
que é permanente e fica na sequência normal.

### 10. Logs do Kafka Connect

Os comandos Python da fase (`connect.*` e `contracts`) logam JSON estruturado. Os logs do próprio
Kafka Connect (imagem do Debezium 3.1.3, `reload4j` do Kafka 3.9) saem em texto. A trilha
estruturada do componente é o estado pela REST (com trace higienizado), as métricas JMX no
Prometheus e os eventos JSON dos comandos.

Conferido em 2026-12-13: a imagem só oferece `LOG_LEVEL` sobre o `log4j.properties` com
`PatternLayout` em texto; não há layout JSON sem trocar o sistema de logs da imagem. Fica o desvio
registrado no Complexity Tracking do plano.

### 11. Ajustes descobertos na validação contra o Azure

- A porta de métricas JMX do Connect (9404) passou a ser publicada em `127.0.0.1`: sem ela, o
  `make cdc-up ESPERAR=1` não consegue ver o fim do retrato.
- Os endereços padrão usam `127.0.0.1` em vez de `localhost`, inclusive o endereço externo
  anunciado pelo Redpanda: no Windows, cada conexão a `localhost` tentava IPv6 primeiro e perdia
  ~2 s.
- Remover o conector agora apaga antes as posições salvas no Kafka Connect (`stop` e
  `DELETE /offsets`, KIP-875). Sem isso, um `cdc-down` seguido de `cdc-up` sem derrubar a stack
  retomaria da posição antiga com um slot novo e abriria uma lacuna.
- A sonda grava a própria marca (UUIDv5 da rodada + número da amostra) em vez de usar
  `RETURNING`, que exigiria `SELECT` do papel `simulador`.

### 12. Mudança incompatível vinda do banco

Mudar o tipo de uma coluna capturada gera um schema que o registro recusa (`BACKWARD`), e o
conector falha com o motivo visível no estado (teste
`test_mudanca_de_tipo_no_banco_derruba_o_conector_de_forma_visivel`). Remover uma coluna, ao
contrário, gera uma versão aceita pelo `BACKWARD` em tempo de execução: a política do projeto
que trata a remoção como incompatível só é aplicada pelo CI, no PR que traz a migração junto com
os contratos exportados. A spec previa a recusa pelo registro nos dois casos; a diferença fica
registrada aqui e no `contracts/README.md`.

### 13. Rastreio nos logs pela posição no log do banco

O princípio VI pede logs com `evento_id` ou `alerta_id`. Esses identificadores nascem com os
eventos de domínio da fase 3. Na captura, a chave de rastreio de ponta a ponta é a posição no log
do banco: cada evento traz `source.lsn` e `source.txId`, e os logs dos comandos carregam a mesma
posição (`lsn_estavel` em `reconciliacao_concluida`, `confirmed_flush_lsn` em `slot_medido` e
`retrato_concluido`). A sonda de latência usa `execucao_id`.

## Consequências

- **Fase 3**: lê os tópicos `cdc.core.*` sabendo que cada sessão recomeça com um retrato
  (`op=r`) e que podem chegar repetidos depois de uma retomada (entrega pelo menos uma vez). A
  deduplicação no serving é dela.
- **Fase 3**: produz `credito.contrato.faixa_atraso.v1` e `credito.alerta.v1` contra contratos que
  já existem e já estão registrados, e usa os tópicos `dlq.*` que já foram criados.
- **Fase 5**: monta o painel "Saúde do pipeline" e os alertas a partir das métricas
  `creditpulse_slot_*` e das do Debezium, e usa o procedimento do slot do README no runbook.
