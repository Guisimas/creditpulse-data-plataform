# CreditPulse

![CI](https://github.com/Guisimas/creditpulse-data-platform/actions/workflows/ci.yml/badge.svg)

Plataforma de dados de crédito em tempo real: captura de mudanças do banco transacional,
processamento em streaming e camada analítica.

A **fase 1 (Fundação)** entrega a infraestrutura no Azure como código, o banco transacional com
migrações versionadas e um simulador que carrega 12 meses de histórico e depois segue ao vivo
num relógio acelerado. A **fase 2 (CDC e contratos)** liga esse banco ao barramento de eventos:
cada mudança vira um evento Avro num tópico do Redpanda, com contrato versionado e checado no CI.
Este arquivo é o roteiro para subir tudo do zero.

## Pré-requisitos

- Docker Desktop (no Windows, com WSL2), GNU make, [`uv`](https://docs.astral.sh/uv/),
  Terraform ≥ 1.11 e Azure CLI.
- Uma assinatura do Azure em que você possa criar resource groups e atribuir papéis, e um tenant
  em que você possa registrar aplicativos (o Flink usa um service principal próprio, fase 3).
- `az login` feito na assinatura certa (`az account show`).

Se a rede inspeciona o TLS (proxy corporativo ou antivírus que reemite certificados):

- defina `UV_SYSTEM_CERTS=1` no ambiente, para o `uv` baixar os pacotes;
- exporte a CA pública dessa inspeção em PEM para `docker/ca-extra/<nome>.crt`. A pasta é
  ignorada pelo Git, e a imagem do simulador acrescenta a CA à sua cadeia só no build.

## Roteiro da fase 1

### 1. Configuração local

```sh
cp .env.example .env
```

Preencha no `.env` só os campos da fase 1: `SUBSCRIPTION_ID`, `REGIAO` (vazio = `brazilsouth`),
`IP_LOCAL` (seu IP público, o único liberado no banco e no cofre), `EMAIL_ALERTA` (recebe o
alerta de orçamento) e, se quiser, `ORCAMENTO_USD` (vazio = 5). **Nenhuma senha é digitada à
mão**: o `make env` as copia do Key Vault.

Confira que os testes locais passam (exigem Docker, para o Postgres descartável):

```sh
make test
```

### 2. State remoto do Terraform (uma vez por máquina)

```sh
make bootstrap
```

Cria (ou encontra, numa segunda máquina) o resource group `rg-creditpulse-tfstate` com a conta
de armazenamento do state, e grava os `backend.hcl` locais. O state sobrevive ao `infra-down`.

### 3. Ambiente de nuvem

```sh
make infra-up   # cria ou atualiza: Postgres, data lake, Key Vault, Event Grid, Function App,
                # Log Analytics e alerta de orçamento
make env        # copia endpoints e senhas do Key Vault para o .env (nunca as imprime)
```

Se o `IP_LOCAL` mudar, atualize o `.env` e rode `make infra-up` de novo: só o firewall muda. Se
outra pessoa estiver aplicando o mesmo state, o comando espera a trava por até 30 minutos.

### 4. Banco transacional

```sh
make migrate          # aplica as migrações pendentes e ativa os papéis simulador e debezium
make migrate-status   # mostra o que está aplicado, pendente ou com checksum divergente
```

Uma migração aplicada nunca é editada: mudanças entram como arquivo novo em `db/migrations/`.

### 5. Carga histórica

```sh
make seed             # 12 meses: cerca de 20 mil clientes, 30 mil contratos, 600 mil parcelas
```

A carga é determinística (a mesma semente gera as mesmas linhas) e pode ser interrompida: rodar
`make seed` de novo continua do último dia fechado. Num banco com dados de outra semente ou
configuração, o comando recusa e pede `make seed LIMPAR=1`, que apaga o `core` (menos `produto`)
e carrega de novo. A configuração fica em `simulator/config/padrao.toml`.

### 6. Ao vivo

```sh
make live                          # 1 dia simulado por minuto, 20 linhas/s de originação
make live RITMO=10 MAX_MINUTOS=15  # ritmo de 5 a 50 e duração máxima
```

Para no `Ctrl+C` ou ao atingir a duração máxima (padrão 120 minutos); não roda sozinho. Ao
religar, continua da próxima operação do dia em que parou. O log (JSON, em `stderr`) registra,
por dia, o evento `minuto_ao_vivo` com o ritmo medido.

### 7. Remoção

```sh
make infra-down       # remove o resource group da fase inteiro (o state fica)
```

O cofre é apagado de vez (sem retenção), então um `make infra-up` seguinte recria tudo com um
sufixo novo. Rode `make env` depois de recriar.

## Roteiro da fase 2 — CDC e contratos

Pré-requisito: o roteiro da fase 1 até o passo 5 (ambiente, migrações e histórico).

### 1. Migrações e stack local

```sh
make migrate        # inclui a V007 (schema monitoramento: sonda e batimento)
make up             # Redpanda, Kafka Connect, monitor do slot, Prometheus e Grafana
```

O Flink só sobe a partir da fase 3 (perfil `streaming`, veja o roteiro da fase 3).

### 2. Ligar a captura

```sh
make cdc-up ESPERAR=1   # tópicos, regras dos contratos, conector e espera do retrato inicial
make cdc-status         # estado do conector, do slot e do retrato
```

O `cdc-up` cria os tópicos de `connect/topicos.toml` (a criação automática fica desligada),
define a regra de compatibilidade de cada subject, registra os contratos de domínio e registra o
conector `creditpulse-cdc` a partir de `connect/creditpulse-cdc.json`. A senha do papel
`debezium` chega ao Kafka Connect por variável de ambiente (`${env:PG_DEBEZIUM_SENHA}`) e não
aparece na configuração devolvida pela API.

**Política de sessão**: cada subida da stack começa com tópicos vazios e refaz o retrato inicial
completo (~1,1 milhão de linhas, alguns minutos). O `make down` remove o conector e o slot de
replicação antes de derrubar a stack, para o banco não reter WAL com a stack desligada. Use
sempre `make down`, nunca `docker compose down` direto.

### 3. Medir e reconciliar

```sh
make latencia DURACAO_MIN=30 SAIDA=docs/evidencias/fase-2/latencia.json   # com `make live` ligado
make reconciliar                   # com o simulador parado: estado dos tópicos × banco
make reconciliar RETRATO=1         # contagem do retrato inicial × banco
```

A latência é medida por uma sonda com um relógio só (linha gravada em
`monitoramento.sonda_latencia` e cronometrada até chegar ao tópico). A reconciliação reconstrói o
último estado de cada linha a partir dos tópicos e compara contagem e soma exata dos valores
monetários; ela recusa rodar (saída 2) se perceber o simulador ligado.

### 4. Contratos

Os schemas Avro ficam em `contracts/` (um arquivo por subject). Convenções, comandos e a política
de evolução estão em [`contracts/README.md`](contracts/README.md). O job `contratos` do CI deixa o
build vermelho em qualquer mudança incompatível.

### 5. Slot de replicação

O serviço `monitor-slot` mede o WAL retido pelo slot `creditpulse_slot` a cada 30 s
(`localhost:9405/metrics`) e registra no log:

- `slot_perto_do_limite` (aviso) a partir de 768 MiB;
- `slot_acima_do_limite` (erro) acima de 1 GiB.

Ele não remove o slot sozinho, porque isso abriria uma lacuna nos eventos. Ao ver o aviso, siga
[Slot de replicação](docs/runbook.md#slot-de-replicacao) no runbook.

`make slot` mostra o estado do slot a qualquer momento.

### 6. Mudança incompatível vinda do banco

As duas mudanças incompatíveis vindas do banco se comportam de jeitos diferentes:

- **Mudar o tipo** de uma coluna capturada: o registro de schemas recusa a nova versão e o
  conector falha. `make cdc-status` mostra a cadeia de causas, sem segredos.
- **Remover uma coluna** (`DROP COLUMN`): na regra `BACKWARD`, a versão sem o campo é aceita pelo
  registro e a captura segue normalmente. Quem barra essa mudança é o CI, no PR que traz a
  migração junto com os contratos exportados (`make contratos-exportar`).

Nos dois casos, o caminho é o da política de evolução: tópico `.v2`, escrita dupla e ADR, antes
da migração no banco. Detalhes em [`contracts/README.md`](contracts/README.md).

## Roteiro da fase 3 — Processamento em streaming

Pré-requisito: o roteiro da fase 2 com a captura ligada (`make cdc-up ESPERAR=1`). Decisões em
[`docs/adr/012-processamento-streaming.md`](docs/adr/012-processamento-streaming.md).

### 1. Ambiente e variáveis

```sh
make infra-up   # cria também o service principal do Flink, com papel só no container bronze
make env        # grava no .env PG_FLINK_SENHA e FLINK_SP_CLIENT_ID/_TENANT_ID/_CLIENT_SECRET
make migrate    # inclui o banco serving (S###) e o papel flink_writer
```

As variáveis novas do `.env` são geradas pelo `make env` a partir do Terraform e do Key Vault:
`PG_FLINK_SENHA` (papel `flink_writer` do `serving`) e `FLINK_SP_*` (identidade do Flink no ADLS).
Nenhuma é escrita à mão. A senha do service principal vence em 90 dias; o `make env` avisa
(`segredo_flink_vencendo`) a 15 dias do vencimento, e um `make infra-up` gera outra.

### 2. Subir e descer os jobs

```sh
make flink-build        # imagem creditpulse/flink (jar, SQL e regras.toml)
make streaming-up       # tópicos valido/interno, contratos e os sete jobs, nesta ordem
make streaming-status   # estado, checkpoints e atraso de consumo de cada job
make streaming-down     # para cada job com savepoint; o próximo streaming-up retoma dele
```

`JOBS=validador,posicao` sobe só alguns jobs, e `SEM_SAVEPOINT=1` ignora o savepoint. O
`make down` para tudo sem savepoint e apaga o estado: a sessão seguinte refaz o retrato.

| Job | O que faz | Saída |
|---|---|---|
| `validador` | regras DQ-01 a DQ-06 sobre `cdc.core.*` e o dia simulado de cada evento | `valido.core.*`, `dlq.cdc` |
| `posicao` | posição de cada contrato e transição de faixa de atraso, atômica por transação | `credito.contrato.faixa_atraso.v1`, `serving.posicao_contrato` |
| `carteira` | posição da carteira e features por cliente | `serving.posicao_carteira`, `serving.cliente_features` |
| `velocity` | propostas demais por CPF ou dispositivo numa janela | `credito.alerta.v1` |
| `concentracao` | originação recente concentrada num segmento (UF e modalidade) | `credito.alerta.v1` |
| `espelho` | grava transições e alertas do domínio no serving, sem duplicar | `serving.transicao_faixa`, `serving.alerta` |
| `arquivamento` | todo evento validado em Parquet, por tabela e dia simulado | ADLS `bronze/historico/cdc/` |

Os limites das regras (janelas, razões, espera da referência órfã) ficam em
`flink/config/regras.toml`; depois de mudar, rode `make streaming-down`, `make flink-build` e
`make streaming-up`.

### 3. Dado ruim: injetar, conferir e reprocessar

```sh
make injetar-falhas                    # um caso por regra (flink/falhas/catalogo.toml); CASOS=... escolhe
make conferir-dlq                      # cada caso na DLQ com a regra certa (DQ-06 espera ~6 min)
make reprocessar-dlq REGRA=DQ-06       # lista o que seria reenviado
make reprocessar-dlq REGRA=DQ-06 CONFIRMAR=1 [CORRECAO=arquivo.toml]   # reenvia ao tópico de origem
```

Um evento reprovado vai para a `dlq.cdc` com os bytes originais, a regra e o motivo nos
cabeçalhos; os jobs não reiniciam por dado ruim. Um alerta que viola o contrato de domínio vai para
a `dlq.dominio`.

### 4. Reconciliar, medir e conferir

```sh
make reconciliar-serving SAIDA=...   # com o simulador parado: oltp × serving e arquivo × tópicos
make arquivo-conferir                # só o arquivo: linhas por tabela × mensagens validadas
make latencia-e2e DURACAO_MIN_E2E=120 SAIDA=...   # com `make live` ligado: p95 ponta a ponta
make alertas-conferir SAIDA=...      # rajadas e concentração injetadas × alertas no serving
make memoria DURACAO_MIN_MEMORIA=120 SAIDA=...    # pico de memória da stack (docker stats)
```

A reconciliação espera o atraso de consumo zerar por 30 s e compara por modalidade (contagem e
soma exata do saldo), por status, duplicidades e o arquivo. Ela termina com código 1 se houver
qualquer diferença.

### 5. Validar numa VM temporária

Se a stack não couber na sua máquina (ela pede ~8 GB livres), a validação roda numa VM Linux de
16 GB no Azure, na mesma região do banco:

```sh
make vm-validacao-up                         # cria, prepara, copia o repositório e o .env, libera o firewall
bash infra/validacao_vm.sh ssh               # shell na VM (repositório em ~/CreditPulse)
bash infra/validacao_vm.sh trazer docs/evidencias/fase-3   # traz as evidências
make vm-validacao-down                       # apaga a VM e as regras de firewall
```

Sempre apague no fim. Parada, a VM ainda cobra disco e IP (~US$ 40/mês com o disco Premium, acima
do orçamento), e recriá-la leva poucos minutos.

### 6. Quando um job falha

Siga [Job do Flink](docs/runbook.md#job-do-flink) no runbook.

## Roteiro da fase 4 — Consumo

Pré-requisito: o roteiro da fase 3 com os jobs gravando o `serving`. Decisões em
[`docs/adr/013-consumo.md`](docs/adr/013-consumo.md).

### 1. Webhook, ambiente e Function

1. No Discord, crie um webhook no canal de alertas (Editar canal > Integrações > Webhooks) e
   cole a URL em `DISCORD_WEBHOOK_ALERTAS` no `.env`. A URL é segredo: quem a tem posta no canal.
2. Suba o ambiente e publique a Function:

```sh
make infra-up          # cria o service principal do relay e guarda os segredos novos no cofre
make env               # grava no .env as senhas dos papéis, a chave da API e o RELAY_SP_*
make migrate           # S003 (pd_contrato, resumo_envio, visão alerta_consumo) e os papéis novos
make funcao-publicar   # empacota e publica a Function, depois cria a assinatura do Event Grid
```

O `make env` grava `PG_API_SENHA`, `PG_POWERBI_SENHA`, `PG_ALERTA_ENVIO_SENHA`,
`API_CHAVE_DEMO`, `API_CHAVES_SHA256` (só o hash, o que a API conhece) e `RELAY_SP_*`. Nenhuma
dessas variáveis é escrita à mão. A Function recebe o webhook e a senha do papel `alerta_envio`
pela configuração da aplicação, escrita pelo Terraform.

### 2. API e relay de alertas

```sh
make consumo-build   # imagem creditpulse/consumo (API e relay)
make consumo-up      # api em 127.0.0.1:8000 e alert-relay (métricas e saúde em 127.0.0.1:9406)
make consumo-down
```

Os endpoints de dados pedem o cabeçalho `X-API-Key` com o valor de `API_CHAVE_DEMO`:

```sh
curl -s -H "X-API-Key: $API_CHAVE_DEMO" localhost:8000/v1/carteira?modalidade=pessoal
curl -s -H "X-API-Key: $API_CHAVE_DEMO" localhost:8000/v1/contratos/1234
curl -s -H "X-API-Key: $API_CHAVE_DEMO" "localhost:8000/v1/alertas?tipo=VELOCITY_CHECK&limite=20"
curl -s localhost:8000/health    # sem chave, assim como /metrics e /docs
```

| Endpoint | O que devolve |
|---|---|
| `GET /v1/clientes/{id}/risco` | features do cliente, contratos e o PD do dia de cada um |
| `GET /v1/contratos/{id}` | posição, PD do dia e transições de faixa do contrato |
| `GET /v1/carteira?modalidade=&uf=` | totais do recorte, recalculados dos saldos, e os segmentos |
| `GET /v1/alertas?tipo=&severidade=&desde=&ate=&limite=&cursor=` | alertas do mais recente ao mais antigo, com CPF mascarado; paginação por `proximo_cursor` |

Dinheiro e percentuais saem como texto decimal (`"15230.45"`). O contrato fica em
`contracts/api/openapi.json`; depois de mudar uma rota ou um modelo de propósito, rode
`make api-contrato` e revise o diff. `make api-carga` mede o p95 (20 req/s por 10 min) e grava
em `docs/evidencias/fase-4/`.

O relay lê `credito.alerta.v1` e publica no Event Grid. Rajada e concentração saem uma a uma; os
contratos que passaram de 90 dias de atraso saem num resumo por dia simulado. A Function envia ao
canal e marca o envio em `serving.alerta`. `make alertas-entrega SAIDA=...` mede o tempo de cada
alerta do `serving` até o canal (meta de 30 s) e também desde o commit de origem (registrado, sem
meta).

### 3. Power BI

O relatório lê o `serving` em DirectQuery com o papel `powerbi_reader` (somente leitura):
servidor `PG_HOST`, banco `serving`, usuário `powerbi_reader`, senha `PG_POWERBI_SENHA`. O
Postgres só aceita o IP de `IP_LOCAL`. As medidas estão em `powerbi/medidas.dax`, e a definição de
cada número está em [`docs/metricas.md`](docs/metricas.md). As páginas "Carteira ao vivo" e
"Atraso e alertas" atualizam sozinhas a cada 5 s.

Cada ambiente novo tem outro servidor. Antes de atualizar o relatório, troque-o em **Transformar dados →
Configurações da fonte de dados → Alterar Fonte**, em todas as fontes listadas. Tabela que ficar no servidor
antigo deixa os visuais dela vazios.

Para conferir o relatório contra o banco:

```sh
make pagamento-marcado CONTRATO=1234   # paga uma parcela futura; o saldo do segmento cai no relatório
make over90-referencia SAIDA=...       # over90 por modalidade, para comparar com o cartão do relatório
```

O `make pagamento-marcado` funciona com o simulador ligado ou parado. Sem outros eventos, o pagamento
chega ao `serving` em até 60 s (medido: 21 a 37 s, ADR 014, decisões 10 e 11).

### 4. Quando um alerta fica `falhou`

`serving.alerta.status_envio` mostra o estado de cada alerta (`pendente`, `enviando`, `enviado`,
`falhou`). O `motivo` diz por que falhou:

| Motivo | O que aconteceu | O que fazer |
|---|---|---|
| `http_<código>`, `conexao_recusada`, `orcamento_esgotado`, `mensagem_invalida: ...` | a mensagem comprovadamente não saiu (erro do Discord, canal fora do ar ou corpo recusado) | corrija a causa (webhook apagado, por exemplo) e rode `make alertas-reenviar` |
| `nao_entregue` | o Event Grid desistiu depois de 10 tentativas em 10 min (Function fora, por exemplo) | `make alertas-reenviar` |
| `envio_incerto` | o tempo esgotou depois do envio do pedido; a mensagem pode ter saído | olhe o canal; se a mensagem não está lá, `make alertas-reenviar INCLUIR_INCERTOS=1` |

`ALERTA=<alerta_id>` reenvia um alerta só. Sem `INCLUIR_INCERTOS=1`, os envios incertos ficam de
fora, para não duplicar mensagem. Um alerta `enviando` por mais de 2 min vira `envio_incerto`
sozinho (a Function morreu no meio do envio).

### 5. Troca de segredos

Se um segredo vazar, troque-o assim:

- **Chave da API**: `make infra-up TROCAR=api_chave_demo`, `make env` e
  `docker compose --profile consumo up -d --force-recreate api`. A chave antiga deixa de valer
  quando a API reinicia com o hash novo. Avise os sistemas que usam a chave.
- **URL do webhook**: no Discord, exclua o webhook vazado (a URL antiga para de funcionar na
  hora) e crie outro. Ponha a URL nova em `DISCORD_WEBHOOK_ALERTAS` e rode `make infra-up`, que
  atualiza o cofre e a configuração da Function. Alertas que falharem nesse meio-tempo saem com
  `make alertas-reenviar`.
- **Senhas dos papéis** `api_reader`, `powerbi_reader` e `alerta_envio`:
  `make infra-up TROCAR=api` (ou `powerbi`, `alerta_envio`; vários separados por vírgula),
  `make env` e `make migrate`, que aplica a senha nova ao papel. Depois, para a API, recrie o
  contêiner `api`. Para o Power BI, atualize a credencial da fonte de dados. A Function recebe a
  senha nova pelo próprio `infra-up`.

## Roteiro da fase 5 — Operação

```sh
make observabilidade-up              # painel "Saúde do pipeline" e alertas em http://127.0.0.1:3000
make replay-ponto                    # guarda um estado do serving e dos jobs
make replay DATA=... [CONFIRMAR=1]   # refaz o serving relendo os eventos da sessão
make chaos CASO=1                    # derruba uma parte e prova que nada se perdeu nem se repetiu
```

- **Quando um alerta dispara**: [`docs/runbook.md`](docs/runbook.md), do sintoma à confirmação.
- **Caos**: caso 1, captura parada por 5 minutos; caso 2, TaskManager morto com uma janela de rajada
  aberta; caso 3, reinício do Postgres, provocado com `make chaos-reiniciar-postgres` na máquina do
  operador. O pipeline tem 10 minutos para voltar sozinho, e o relatório vai para
  `docs/evidencias/fase-5/`.

## Roteiro da fase 6 — Analítico

Um caminho de lote ao lado do streaming: o Databricks (Free Edition, serverless) lê o histórico em
Parquet do data lake, mantém o estado das tabelas em Delta e grava no `serving` a curva de safra
(`safra_mensal`), o roll rate (`roll_rate_mensal`) e a probabilidade de inadimplência de cada
contrato (`pd_contrato`). O Power BI ganha as páginas Safras, Roll rate e Risco, e a API passa a
devolver o PD do dia. Fórmulas em [`docs/metricas.md`](docs/metricas.md); decisões no
[ADR 015](docs/adr/015-analitico.md).

> **Dados sintéticos.** Toda a carteira vem do simulador, que piora de propósito a safra de
> abril de 2025. As métricas do modelo (AUC, Gini, calibração) medem o quanto ele reencontra os
> padrões que o simulador criou; não dizem nada sobre crédito de verdade.

### 1. Workspace e publicação

`DATABRICKS_HOST` e `DATABRICKS_TOKEN` (token pessoal do workspace) vão à mão no `.env`, antes do
bloco gerado. Depois do `make infra-up`, `make env` e `make migrate`:

```sh
make analitico-segredos    # copia do Key Vault para o secret scope `creditpulse` do workspace
make analitico-publicar    # monta o wheel do pacote `analitico` e publica os dois jobs (bundle)
```

O CI só valida o bundle contra o schema da CLI (`make analitico-conferir-bundle`, sem login);
nenhum token do Databricks fica no GitHub, e o deploy é por este comando local.

### 2. Treinar o modelo

```sh
make treino-pd               # só as datas de treino e teste e os retratos por data
make treino-pd CONFIRMAR=1   # treina, registra no MLflow e, se vencer, move o alias `em_uso`
```

Regressão logística (base) contra árvores com gradient boosting, divisão por data (as mais antigas
no treino). O modelo de árvores só é promovido com AUC maior que o da base. São precisos pelo
menos 3 fins de mês com 12 meses completos depois deles: o histórico de 2025 mais umas 2 h ao vivo.

### 3. Carga diária e agendamento

```sh
make carga-diaria                    # abre a regra do firewall, roda o job, fecha a regra
make carga-diaria FORCAR=2025-06-30  # recalcula esse dia sem ler partição nova
make carga-status                    # últimas execuções, runs ativos, regras abertas, modelo em uso
make carga-agendar HORA=05:00        # na VM: todo dia às 5h de Brasília pelo cron
make carga-desagendar
```

O Postgres só aceita o Databricks durante a carga: o orquestrador cria uma regra ampla, dispara o
job, espera até 60 min e apaga a regra no fim, inclusive em falha e Ctrl+C. Uma regra esquecida
aberta dispara o alerta "Regra ampla esquecida"; `make firewall-fechar-sobra` apaga as sobras, e o
`make infra-down` também. `CARGA_PAUSADA=1` no `.env` suspende as cargas; `CARGA_DIARIA_INICIO`
liga a cobrança do alerta "Carga diária atrasada" (8h de Brasília).

### 4. Conferir

```sh
make safra-conferir SAFRAS=3   # over90 de safras sorteadas, recalculado por SQL no banco transacional
make roll-rate-conferir        # cada origem soma 100%
make pd-conferir               # toda versão de modelo no serving está registrada no catálogo
make analitico-retrato SAIDA=a.json && make analitico-comparar A=a.json B=b.json
```

## Qualidade e segurança

```sh
make test       # ruff, pytest (Testcontainers), terraform fmt/test nas três raízes
make lint       # só ruff e terraform fmt
make segredos   # gitleaks no repositório e nos logs de criação (infra/logs/)
```

O CI (`.github/workflows/ci.yml`) roda, a cada push, os mesmos testes em jobs separados: o estilo do
Python e do Terraform (`lint`), os unitários do Python com a conferência do OpenAPI da API (`unitarios`), os que sobem Postgres,
Redpanda, Kafka Connect e Flink descartáveis (`integracao`) e os dos jobs do Flink (`java`, com
`mvn -B verify`). Também roda a validação do Terraform, a checagem de compatibilidade dos contratos
e a varredura de segredos. Sem Docker, use `uv run pytest -m "not integracao"`. Senhas existem só no Key Vault, no state remoto (criptografado) e no
`.env` local, que nunca é versionado.

## Onde está cada coisa

| Pasta | Conteúdo |
|---|---|
| `infra/bootstrap/` | Terraform do state remoto e da identidade só de leitura do CI |
| `infra/terraform/` | Terraform da fase 1 (módulos em `modules/`) |
| `infra/operar.py` | Orquestração de `bootstrap`, `infra-up`, `infra-down` e `env` |
| `db/migrations/` | Migrações SQL versionadas (`V###__descricao.sql`) |
| `db/migrar.py`, `db/papeis.py` | Executor de migrações e ativação dos papéis |
| `simulator/` | Simulador (`python -m simulator seed` / `live`) e sua imagem |
| `connect/` | Configuração do conector, tópicos, operação da captura, reconciliação, sonda e monitor do slot |
| `contracts/` | Contratos Avro (`cdc/`, `dominio/`, `valido/`, `interno/`) e a checagem de compatibilidade |
| `flink/` | Jobs do Flink (Java em `src/`, SQL em `sql/`, regras em `config/`) e a operação em Python |
| `observability/` | Painel e alertas do Grafana e o serviço `monitor-saude` |
| `tests/caos/` | Os três experimentos de caos |
| `docs/runbook.md` | O que fazer quando um alerta dispara |
| `docker/ops/` | Imagem dos serviços `monitor-slot` e `monitor-saude` |
| `api/` | API de risco (`/v1`), contrato OpenAPI e medição de carga |
| `alert_relay/` | Relay dos alertas para o Event Grid, reenvio e medição do tempo de entrega |
| `functions/alertas/` | Azure Function que envia os alertas ao canal e marca o envio |
| `analitico/` | Caminho analítico: leitura do histórico, estado Delta, safra, roll rate, modelo de PD, jobs, orquestrador da VM e conferências |
| `databricks/` | Bundle dos jobs (`databricks.yml`) e parâmetros da carga (`config/carga.toml`) |
| `powerbi/` | Medidas DAX do relatório |
| `docker/consumo/` | Imagem da API e do relay |
| `docs/adr/` | Decisões de arquitetura |
| `docs/evidencias/fase-1/` | Evidências dos critérios da fase 1 |
| `docs/evidencias/fase-2/` | Evidências dos critérios da fase 2 |
| `docs/evidencias/fase-3/` | Evidências dos critérios da fase 3 |
| `docs/evidencias/fase-4/` | Evidências dos critérios da fase 4 |
| `docs/evidencias/fase-5/` | Evidências dos critérios da fase 5 |
| `docs/evidencias/fase-6/` | Evidências dos critérios da fase 6 |
| `spikes/` | Fase 0 (validação de viabilidade) |

## Fase 0 — validação de viabilidade

A fase 0 testou as premissas de rede, custo e capacidade antes da construção. Seus alvos têm o
prefixo `spike-` (por exemplo, `make spike-infra-up`, `make spike-v3`, `make spike-adr`), e a
infraestrutura de teste fica em `spikes/terraform/`, separada da fase 1.

- Como reproduzir: [spikes/README.md](spikes/README.md)
- Decisão: [docs/adr/009-viabilidade-fase-0.md](docs/adr/009-viabilidade-fase-0.md)
