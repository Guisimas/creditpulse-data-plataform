# US1 — Ambiente de nuvem como código

- **Data**: 2026-12-11
- **Região**: brazilsouth
- **Sufixo desta criação**: `kfhab1`
- **Roteiro**: quickstart, passos 2 e 6
- **Logs**: `infra/logs/` (fora do Git, varridos pelo `make segredos`)

## State remoto (FR-003)

| Passo | Resultado |
|---|---|
| `make bootstrap` (1ª vez nesta máquina) | Criou `rg-creditpulse-tfstate`, a conta `stcptfstate9o5d5e` e o container `tfstate`; aplicou com backend local temporário e migrou o próprio state. A primeira tentativa de `init` remoto esperou 2 ciclos pela propagação do papel `Storage Blob Data Contributor`, como previsto (research R2). Tempo: 4 min 21 s. |
| Blobs no container `tfstate` | `bootstrap.tfstate`, `fundacao.tfstate` |

## Criação (SC-001, US1 cenário 1)

| Execução | Resultado | Tempo |
|---|---|---|
| `make infra-up` (1ª) | Criou todos os recursos, mas falhou no último: o Azure declara o parâmetro `max_slot_wal_keep_size` somente leitura (`ReadOnlyParameter`). O parâmetro saiu do módulo, como previa o risco do plano (research R5). | 13 min 48 s |
| `make infra-up` (2ª, depois da correção) | Completou a partir do estado parcial, sem duplicar nada (caso de borda "Criação interrompida"): `0 added, 0 changed, 0 destroyed` | 57 s |
| **Total da criação** | | **cerca de 15 min** de relógio de parede (limite: 30 min) |

O computador ficou em suspensão das 19:05 às 19:13 UTC durante a 1ª execução, então o tempo
efetivo de criação foi menor que o medido.

Recursos em `rg-creditpulse` (`az resource list`):

| Tipo | Nome |
|---|---|
| PostgreSQL Flexible Server | `psql-creditpulse-kfhab1`, com os bancos `oltp` e `serving` |
| Data lake (ADLS Gen2) | `stcpdlkfhab1` |
| Key Vault | `kv-creditpulse-kfhab1` |
| Event Grid topic | `evgt-creditpulse-alertas-kfhab1` |
| Function App (Flex Consumption, sem funções) e plano | `func-creditpulse-kfhab1`, `asp-func-creditpulse-kfhab1` |
| Storage da função | `stcpfnkfhab1` |
| Log Analytics | `log-creditpulse-kfhab1` |
| Orçamento (escopo do resource group) | `orcamento-creditpulse`, US$ 5,0 |

## Idempotência e trava (SC-002, caso de borda "Estado travado")

| Execução | Resultado |
|---|---|
| `make infra-up` (3ª, sem mudanças) | `No changes`, `0 added, 0 changed, 0 destroyed` (1 min 05 s) |
| Dois `make infra-up` simultâneos (o 2º iniciado 8 s depois) | Ambos saíram com 0 e `0 added, 0 changed, 0 destroyed`; o 2º esperou o lease do state (`-lock-timeout=30m`) e terminou depois do 1º, sem erro de trava |

## Troca de IP (caso de borda "Firewall")

| Passo | Resultado |
|---|---|
| `IP_LOCAL` trocado para outro IP + `make infra-up` | `0 added, 2 changed, 0 destroyed`: regra `ip-local` do banco e regra de IP do cofre atualizadas no lugar, sem recriação |
| `IP_LOCAL` de volta + `make infra-up` (1ª tentativa) | **Falhou**: o refresh não lia os segredos do cofre, cujo firewall já bloqueava o IP real (`ForbiddenByFirewall`). Defeito de projeto: uma troca real de IP trancaria o operador para fora. |
| Correção | `make infra-up`/`infra-down` passam a incluir o `IP_LOCAL` atual nas regras do cofre pelo plano de controle antes do `apply` (research R6; testes em `infra/tests/test_operar.py`) |
| `make infra-up` com a correção | Evento `cofre_ip_liberado`, depois `0 added, 2 changed, 0 destroyed`; banco e cofre só com o `IP_LOCAL` original |

## Segurança (FR-005, FR-006, SC-003)

| Conferência | Resultado |
|---|---|
| Regras de firewall do Postgres | Só `ip-local`, com o IP do `.env` (início = fim) |
| Parâmetros do Postgres | `wal_level=logical`, `max_replication_slots=10`, `max_wal_senders=10`, `require_secure_transport=on` |
| Key Vault | Rede `Deny` (exceto o IP local), autorização por RBAC |
| `terraform output` | Nenhuma saída com senha |
| `make env` | Escreveu os segredos no `.env` sem imprimi-los (o log omite as chaves) |
| `make segredos` | `no leaks found` no repositório e em `infra/logs/` |

## Remoção (SC-001)

| Conferência | Resultado |
|---|---|
| `make infra-down` | `Destroy complete! Resources: 35 destroyed.`, saída 0, **7 min 31 s** (limite: 30 min) |
| `az group exists -n rg-creditpulse` | `false` |
| Recursos restantes do projeto | 0 (`az resource list` sem nada em `rg-creditpulse`) |
| Cofre | expurgado: `az keyvault list-deleted` vazio, então um `infra-up` seguinte não conflita com cofre retido |
| Orçamento | removido junto com o resource group |
| `az group exists -n rg-creditpulse-tfstate` | `true`: o state sobrevive à remoção (FR-003) |
