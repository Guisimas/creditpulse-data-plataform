# CreditPulse

Plataforma de dados de crédito em tempo real: captura de mudanças do banco transacional,
processamento em streaming e camada analítica.

A **fase 1 (Fundação)** entrega a infraestrutura no Azure como código, o banco transacional com
migrações versionadas e um simulador que carrega 12 meses de histórico e depois segue ao vivo
num relógio acelerado. Este arquivo é o roteiro para subir tudo do zero.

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

## Qualidade e segurança

```sh
make test       # ruff, pytest (Testcontainers), terraform fmt/test nas três raízes
make lint       # só ruff e terraform fmt
make segredos   # gitleaks no repositório e nos logs de criação (infra/logs/)
```

O CI (`.github/workflows/ci.yml`) roda os mesmos testes, a validação do Terraform e a varredura
de segredos a cada push. Senhas existem só no Key Vault, no state remoto (criptografado) e no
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
| `docs/adr/` | Decisões de arquitetura |
| `docs/evidencias/fase-1/` | Evidências dos critérios da fase 1 |
| `spikes/` | Fase 0 (validação de viabilidade) |

## Fase 0 — validação de viabilidade

A fase 0 testou as premissas de rede, custo e capacidade antes da construção. Seus alvos têm o
prefixo `spike-` (por exemplo, `make spike-infra-up`, `make spike-v3`, `make spike-adr`), e a
infraestrutura de teste fica em `spikes/terraform/`, separada da fase 1.

- Como reproduzir: [spikes/README.md](spikes/README.md)
- Decisão: [docs/adr/009-viabilidade-fase-0.md](docs/adr/009-viabilidade-fase-0.md)
