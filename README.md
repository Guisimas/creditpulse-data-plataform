# CreditPulse

Plataforma de dados de crédito em tempo real: captura de mudanças do banco transacional,
processamento em streaming e camada analítica.

A **fase 1 (Fundação)** entrega a infraestrutura no Azure como código, o banco transacional com
migrações versionadas e um simulador que carrega 12 meses de histórico e depois segue ao vivo
num relógio acelerado. A **fase 2 (CDC e contratos)** liga esse banco ao barramento de eventos:
cada mudança vira um evento Avro num tópico do Redpanda, com contrato versionado e checado no CI.
Este arquivo é o roteiro para subir tudo do zero.

## Pré-requisitos

- Docker Desktop (no Windows, com WSL2), GNU make, [`uv`](https://docs.astral.sh/uv/),
  Terraform ≥ 1.9 e Azure CLI.
- Uma assinatura do Azure em que você possa criar resource groups e atribuir papéis.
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

O Flink só sobe a partir da fase 3, com `docker compose --profile streaming up -d`.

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

Ele não remove o slot sozinho, porque isso abriria uma lacuna nos eventos. Ao ver o aviso:

1. Se o conector está parado ou falhou (`make cdc-status`), corrija a causa e religue
   (`make cdc-up`): ele retoma do ponto em que parou e o slot volta a esvaziar.
2. Se não der para religar logo, remova o conector e o slot (`make cdc-down`, ou
   `make slot-remover` com o conector já removido). A próxima subida (`make cdc-up`) refaz o
   retrato inicial, sem perder nada.

`make slot` mostra o estado do slot a qualquer momento.

### 6. Mudança incompatível vinda do banco

Se uma migração remover ou mudar o tipo de uma coluna capturada, o registro de schemas recusa a
nova versão e o conector falha (`make cdc-status` mostra o motivo, sem segredos). O caminho é o
da política de evolução: tópico `.v2`, escrita dupla e ADR, antes da migração no banco.

## Qualidade e segurança

```sh
make test       # ruff, pytest (Testcontainers), terraform fmt/test nas três raízes
make lint       # só ruff e terraform fmt
make segredos   # gitleaks no repositório e nos logs de criação (infra/logs/)
```

O CI (`.github/workflows/ci.yml`) roda os mesmos testes (inclusive os de integração da captura,
marcados `lento`, com Postgres, Redpanda e Kafka Connect descartáveis), a validação do Terraform,
a checagem de compatibilidade dos contratos e a varredura de segredos a cada push. Senhas existem só no Key Vault, no state remoto (criptografado) e no
`.env` local, que nunca é versionado.

## Onde está cada coisa

| Pasta | Conteúdo |
|---|---|
| `infra/bootstrap/` | Terraform do state remoto |
| `infra/terraform/` | Terraform da fase 1 (módulos em `modules/`) |
| `infra/operar.py` | Orquestração de `bootstrap`, `infra-up`, `infra-down` e `env` |
| `db/migrations/` | Migrações SQL versionadas (`V###__descricao.sql`) |
| `db/migrar.py`, `db/papeis.py` | Executor de migrações e ativação dos papéis |
| `simulator/` | Simulador (`python -m simulator seed` / `live`) e sua imagem |
| `connect/` | Configuração do conector, tópicos, operação da captura, reconciliação, sonda e monitor do slot |
| `contracts/` | Contratos Avro (`cdc/`, `dominio/`) e a checagem de compatibilidade |
| `docker/ops/` | Imagem do serviço `monitor-slot` |
| `docs/adr/` | Decisões de arquitetura |
| `docs/evidencias/fase-1/` | Evidências dos critérios da fase 1 |
| `docs/evidencias/fase-2/` | Evidências dos critérios da fase 2 |
| `spikes/` | Fase 0 (validação de viabilidade) |

## Fase 0 — validação de viabilidade

A fase 0 testou as premissas de rede, custo e capacidade antes da construção. Seus alvos têm o
prefixo `spike-` (por exemplo, `make spike-infra-up`, `make spike-v3`, `make spike-adr`), e a
infraestrutura de teste fica em `spikes/terraform/`, separada da fase 1.

- Como reproduzir: [spikes/README.md](spikes/README.md)
- Decisão: [docs/adr/009-viabilidade-fase-0.md](docs/adr/009-viabilidade-fase-0.md)
