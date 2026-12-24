# Validação da fase 3 na VM: onde parou (24/12/2026)

## Ponto atual: rodada 9 concluída, fase 3 aprovada (24/12/2026)

- O roteiro completo rodou do zero (ambiente, VM, testes, sessões 1 e 2, segurança e suíte final).
  Os sete critérios da fase foram aprovados. A latência p95 ficou em 14,4 s: acima da meta
  original de 10 s, dentro da meta revista de 15 s (ADR 012, decisão 20). Evidências em
  `README.md`.
- O Postgres B1ms não é o gargalo (CPU média de 16,5%, sem consumo de créditos). O tempo está no
  cálculo da `posicao` e do `carteira` numa VM de 4 vCPU e nas esperas fixas (ADR 012, decisão 17).
- A VM e o ambiente principal foram apagados em 24/12 (0 recursos restantes). Fica o
  `rg-creditpulse-tfstate`.

O restante deste arquivo é de 21/12, antes da rodada 9.

## Ponto atual: causa das rajadas corrigida, falta validar ao vivo (21/12/2026)

- A VM e o ambiente principal no Azure foram apagados (`make infra-down`, 0 recursos restantes).
  Só ficou o grupo `rg-creditpulse-tfstate`, com o estado do Terraform. O `make infra-up` recria tudo.
- Causa das rajadas sem alerta: os temporizadores na heap com o RocksDB nos jobs SQL (ADR 012,
  decisão 16). Corrigida no código local, com os testes SQL rodando na configuração de produção.
  `mvn verify` passou com 128 testes, e a reprodução da perda deu 24 de 24 rajadas com a correção.
- Decisão 15 (ordem das propostas e tolerância de 60 min) mantida.
- Nada foi commitado.

Para retomar:

1. `make infra-up`, `make env` e `make vm-validacao-up` (o banco novo já vem sem os dias ao vivo
   das rodadas anteriores, então a concentração cai na sessão).
2. Na VM: `uv run pytest flink/tests/test_streaming_velocity.py -s` (~13 min). Ele precisa dar 21
   de 21 antes de seguir.
3. Rodar `testes`, `sessao1` e `sessao2`. A latência (p95 de 17,8 s na rodada 8) e o ajuste do
   RocksDB (decisão 14) ainda não foram medidos.
4. O `NullPointerException` no produtor Kafka (2 vezes na subida dos jobs no teste de 19/12,
   `rajadas-integracao/novo.log`, "this.key is null") foi investigado em 21/12 e não exige
   correção. É um defeito do `kafka-clients`, presente da 3.4.0 à 4.1.0. Um produtor só idempotente
   (os sinks AT_LEAST_ONCE) recebe `COORDINATOR_NOT_AVAILABLE` no `InitProducerId` e procura o
   coordenador de transação com o id nulo. O pedido falha ao ser serializado, e o laço do `Sender`
   registra o erro e descarta só esse pedido. O `InitProducerId` volta para a fila e é repetido até
   o broker responder, e as mensagens só esperam. A mensagem foi reproduzida com o
   `kafka-clients` 3.4.0 (FindCoordinator v1 a v3). Provável origem: o Redpanda recém-criado do
   teste ainda sem o alocador de ids pronto. Isso não foi confirmado, e o erro não aparece nos logs
   da VM. Só passa a importar se o erro se repetir sem parar ou se as mensagens não saírem.

Latência da rodada 8 (análise de 21/12, só com as evidências, sem VM):

- 97% das amostras (3,56 de 3,68 milhões) são fechamentos de dia: a cada minuto ao vivo, os ~30
  mil contratos ativos são regravados em `serving.posicao_contrato`, e cada um conta como uma
  amostra. Fechamentos: p50 de 9,1 s e p95 de 17,8 s, ou seja, ~19 s para regravar
  os 30 mil (~1.600 linhas/s).
- Mudanças de contrato: p50 de 6,3 s. Isso cabe nas esperas de projeto: o watermark de 2 s no
  `validador` e de novo na `posicao`, o lote do JDBC de até 1 s e a captura. O p95 delas (18,2 s)
  vem de ficar na fila atrás da regravação do fechamento.
- O cálculo da `posicao` não é o gargalo: só na JVM, recalcular 10 mil contratos com 12 parcelas
  levou de 0,2 a 0,3 s por subtarefa, com heap e com RocksDB.
- Suspeita principal, não confirmada: a escrita no Postgres B1ms (1 vCore com créditos de CPU),
  que recebe os 30 mil upserts por minuto um comando por linha (`reWriteBatchedInserts=false`). O
  mesmo servidor atende o simulador, o Debezium e as consultas da própria medição. A rodada 8 não
  guardou a CPU do Postgres nem a contrapressão do Flink, e o servidor já foi apagado.
- Implementado em 21/12 (ADR 012, decisão 17, sem commit): o sink do serving grava cada lote num
  único INSERT de várias linhas, e a `sessao1` passa a rodar `make metricas-janela` junto com a
  latência (`metricas-janela.json`). Ao fim da `sessao1`, e antes de apagar o ambiente, rode na
  máquina local: `make metricas-postgres JANELA=docs/evidencias/fase-3/latencia-e2e.json` (CPU e
  créditos do Postgres, `metricas-postgres.json`). Isso exige trazer o `latencia-e2e.json` da VM.
  O Postgres maior fica só para o último caso.

O commit fica para quando tudo passar. Os logs antigos da VM estão em
`infra/logs/vm-validacao-logs-20261219.tgz` (fora do Git).

O restante deste arquivo é de 16/12, antes da rodada 8.

## Validado

- Testes: `ruff`, `pytest` (597 passaram) e `mvn verify` (126) com o código atual (rodada 7).
- Em rodadas anteriores, com versões anteriores do código: retrato e reconciliação inicial com
  diferença zero, injeção e reprocessamento da DLQ, memória (pico de 5248 MiB de 8192), arquivo
  da sessão 1, reconciliação da sessão 2, segredos e CPF. Ver `falhas-validacao-vm.md`.

## Falta

A janela ao vivo de 2 h da sessão 1 nunca chegou ao fim. É ela que mede a latência p95 abaixo de
10 s, os alertas e a reconciliação no fim da sessão. A correção mais recente (tique sem escrita
de estado, ADR 012, decisão 13) ainda não passou por essa janela. Faltam `sessao1` e `sessao2`;
`testes` já passou com o código atual.

## Como retomar

1. O código desta fase ainda não está commitado. Para continuar de outra máquina, ele precisa
   chegar ao repositório.
2. A VM `vm-validacao` (grupo `rg-creditpulse-validacao`, brazilsouth, Standard_D4s_v4, disco
   Premium P15 de 256 GB) está desalocada e cobra só o disco. A chave SSH e o IP ficam em
   `infra/.vm/`, que não vai para o git. De outra máquina, recrie a VM com `make
   vm-validacao-up` depois de apagar a atual, ou copie `infra/.vm/` de forma segura.
3. Ligar a VM (`az vm start -g rg-creditpulse-validacao -n vm-validacao`), copiar o repositório
   (`infra/validacao_vm.sh copiar`) e o roteiro (`infra/validar_fase3_vm.sh` como
   `~/validar.sh`), e rodar `sessao1` e depois `sessao2` no tmux, como diz o cabeçalho do roteiro.
4. Não editar `~/validar.sh` com ele rodando: o bash lê o arquivo aos poucos e reexecuta trechos.
5. Ao terminar: `infra/validacao_vm.sh trazer docs/evidencias/fase-3`, atualizar este arquivo e
   o ADR 012, e apagar a VM (`infra/validacao_vm.sh apagar`).

## Em aberto

- `test_reconciliacao_continua_zero` foi intermitente com paralelismo 3 (rodadas 4 e 6: o
  `serving` mostrava mais contratos ativos que o `oltp`) e passou na rodada 7. Se voltar a
  falhar, investigar o atraso do `posicao` no fim do teste.
- `test_contrato_que_cruza_31_dias` estourou os 180 s uma vez (rodada 5).
