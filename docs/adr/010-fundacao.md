# ADR 010 — Fundação (fase 1)

- **Status**: proposto (vira aceito quando as validações na nuvem estiverem registradas em
  `docs/evidencias/fase-1/`)
- **Data**: 2026-12-11

## Contexto

A fase 1 entrega a base sobre a qual as fases seguintes rodam: infraestrutura do Azure como
código, o banco transacional com migrações versionadas e um simulador de dados de crédito. As
decisões abaixo são as que não decorrem diretamente do PRD e que uma fase futura precisa
conhecer para não desfazê-las por engano.

## Decisões

### 1. Terraform da fase 0 isolado em `spikes/terraform/`

A infraestrutura de teste da fase 0 foi movida para `spikes/terraform/`, com state local
próprio, e seus alvos do Makefile ganharam o prefixo `spike-`. `infra/terraform/` passa a ser só
da fase 1. Assim, um `make infra-down` da fase 1 nunca toca nos recursos de prova, e o código
de prova não precisa seguir as regras de produção.

### 2. State remoto com bootstrap que migra o próprio state

O state fica num container `tfstate` de uma conta de armazenamento do resource group
`rg-creditpulse-tfstate`, sem chave compartilhada (acesso só por Entra ID), com versionamento e
retenção de blobs apagados. A trava é o lease do blob; `infra-up` e `infra-down` esperam por
ela até 30 minutos.

O ovo e a galinha (o state precisa de uma conta que o Terraform cria) é resolvido pelo
`make bootstrap`. Na primeira vez, ele aplica a raiz `infra/bootstrap/` com um backend local
temporário (`backend_override.tf`), grava o `backend.hcl` e migra o próprio state para o
container (`init -migrate-state`). Numa segunda máquina, encontra a conta pelo nome fixo do
resource group e só reconfigura o backend. O resource group do state sobrevive ao
`infra-down`.

### 3. Executor de migrações próprio

As migrações são arquivos `V###__descricao.sql` aplicados por `db/migrar.py`:

- cada arquivo roda numa transação, e uma falha desfaz o arquivo inteiro;
- `public.migracao_aplicada` registra versão, checksum e duração;
- um arquivo já aplicado que mudou interrompe a execução;
- um advisory lock serializa execuções simultâneas.

Flyway e Alembic foram descartados: o primeiro traz uma JVM ao fluxo local, e o segundo, um ORM
e uma camada de abstração sobre um DDL que aqui é escrito à mão. Os papéis `simulador` e
`debezium` nascem sem login nas migrações, e as senhas (do Key Vault) só entram por
`db/papeis.py`, nunca num arquivo versionado.

### 4. Function App no plano Flex Consumption

O plano Linux Consumption (Y1) está em descontinuação. O Flex Consumption (FC1) é o substituto
e fica na cota gratuita. Ele exige uma conta de armazenamento própria sem namespace hierárquico,
então a função não usa o data lake. A variável `regiao_funcao` permite pôr só a função em outra
região, se o FC1 faltar na região principal.

### 5. Relógio simulado para o negócio, relógio real para a auditoria

| Tipo de coluna | Colunas | Quem preenche |
|---|---|---|
| Negócio | `proposta.criado_em`, `proposta.decidido_em`, `pagamento.pago_em`, todas as datas | O simulador, com o instante simulado (dia simulado + fração do dia, UTC-3) |
| Auditoria | `cliente.criado_em`, `cliente.atualizado_em`, `contrato.atualizado_em`, `calendario_operacional.fechado_em` | O banco (DEFAULT e triggers), com a hora real |

Nenhuma regra de atraso usa o relógio real: o dia é o do calendário operacional. Por isso a
idade do cliente (18 a 90 anos, conferida pelo banco na data real de cadastro) é sorteada entre
19 e 87 anos na data simulada. Pelo mesmo motivo, a carga só é aceita se a data real estiver
entre 1 ano antes e 2 anos depois do fim do histórico.

### 6. Ritmo do ao vivo só para a originação

O ritmo configurado (5 a 50 linhas por segundo) mede só a originação: propostas, decisões,
contratos e parcelas novas. Com cerca de 25 mil contratos ativos e um dia simulado por minuto,
só os pagamentos já passariam de 25 linhas por segundo. Um ritmo que somasse tudo seria
inviável no mínimo e sem controle no máximo. Pagamentos e linhas do fechamento do dia são
contados e registrados à parte, no evento `minuto_ao_vivo`.

### 7. Determinismo do simulador por chave, não por ordem

Cada fluxo aleatório (cliente, proposta, destino do contrato, atraso da parcela) tem um gerador
derivado por SHA-256 da semente e das suas chaves. Na carga histórica:

- as chaves primárias são gravadas explicitamente e as sequências avançadas com `setval`, de modo
  que uma carga retomada fica igual, chave por chave, a uma carga direta;
- o CPF vem de uma bijeção de (dia, índice), que é única sem consultar o banco.

No ao vivo, o plano de cada dia só lê o que o próprio dia não altera, e cada operação grava o
ponto de controle na mesma transação. Assim, um religamento continua da próxima operação.

## Consequências

- A fase 2 conecta o Debezium com o papel `debezium` e a publicação `creditpulse_pub`, que já
  existem; `contrato` e `parcela` já têm `REPLICA IDENTITY FULL`.
- A fase 4 só precisa dar papéis à identidade da Function App e publicar o código.
- Uma mudança no gerador do simulador muda os dados de uma semente: ela exige `make seed
  LIMPAR=1`, e o `hash_config` só protege a configuração, não o código.
- O painel de saúde, os alertas operacionais, o `terraform plan` no CI e a autenticação OIDC
  ficam para a fase 5 (plan.md, Complexity Tracking).
