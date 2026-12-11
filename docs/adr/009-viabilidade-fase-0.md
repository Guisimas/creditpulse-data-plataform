# ADR 009 — Viabilidade da fase 0

- **Status**: proposto
- **Região usada**: brazilsouth

## Contexto

A fase 0 testou as premissas da seção 9 do PRD antes de construir o CreditPulse: gravação do Databricks Free Edition no serving (V1), leitura do histórico no ADLS (V2), captura de mudanças do Postgres no Azure pelo Debezium local (V3), memória da stack local (V4) e gratuidade da conta do Azure (P3).

## (a) Vereditos

| Verificação | Veredito | Método adotado | Execuções válidas |
|---|---|---|---|
| V1-escrita-serving | aprovado | python-psycopg | 3 |
| V2-leitura-adls | aprovado | sp+python | 3 |
| V3-cdc-debezium | aprovado | debezium-pgoutput | 10 |
| V4-memoria-stack | aprovado | docker-stats | 3 |
| P3-gratuidade-azure | aprovado | conferencia-portal | 2 |

## (b) Métodos tentados e falhas (FR-016, FR-018)

| Verificação | Execução | Método | Resultado | Causa | Erro |
|---|---|---|---|---|---|
| V1-escrita-serving | 1 | spark-jdbc | falha | plataforma | AnalysisException: [UNSUPPORTED_DATA_SOURCE_WRITE] The input query contains unsupported data source(s). Only csv, json, avro, delta, kafka, parquet, orc, text,  |
| V1-escrita-serving | 2 | python-psycopg | sucesso | — | — |
| V1-escrita-serving | 3 | python-psycopg | sucesso | — | — |
| V2-leitura-adls | 1 | sp+spark | falha | plataforma | AnalysisException: [CONFIG_NOT_AVAILABLE.WITHOUT_SUGGESTION] Configuration fs.azure.account.auth.type.[REDACTED].dfs.core.windows.net is not available.  SQLSTAT |
| V2-leitura-adls | 2 | sp+python | sucesso | — | — |
| V2-leitura-adls | 3 | sp+python | sucesso | — | — |

### Falhas causadas pelos scripts de teste ou pelo ambiente

Estas execuções contam como falha no registro (a regra não descarta falhas), mas não indicam
problema na plataforma:

- **V3 #1 e #5**: o consumidor Kafka do script ficava sem leitura durante a pausa do conector e era
  expulso do grupo (`MAX_POLL_EXCEEDED`); na #5 a máquina também ficou ~38 min congelada por falta
  de memória. Corrigido aumentando `max.poll.interval.ms` para cobrir a pausa.
- **V3 #6**: o slot de replicação ficou ativo a noite toda sem o conector e passou de 1 GiB; a
  proteção tentou removê-lo com o administrador, que no Azure não tem `REPLICATION`. Corrigido:
  o slot é removido com o usuário do Debezium e sempre ao fim de cada execução.
- **V4 #1 e #2**: só conferiam a V3 em paralelo no início da medição. Corrigido para conferir a cada
  amostra; a execução #3 registra a V3 ativa em 91 de 128 rodadas.

## (c) Exceções de privilégio (FR-011)

Nenhuma.

## (d) Janelas de acesso amplo (FR-009, SC-010)

| Motivo | Aberta em | Fechada em | Duração (min) | Violação |
|---|---|---|---|---|
| sonda-banco | 2026-12-10T20:19:07Z | 2026-12-10T20:24:59Z | 5.9 | não |
| V1-escrita-serving | 2026-12-10T20:25:09Z | 2026-12-10T20:31:25Z | 6.3 | não |

## (e) Conta do Databricks verificada (FR-020) e sonda de rede

| Execução | Conta verificada | Postgres DNS/TCP | ADLS DNS/TCP |
|---|---|---|---|
| 1 | sim | True/True | True/True |

## (f) Decisão (regra do FR-020)

- Regras aplicadas: 3
- Caminho analítico: caminho principal (ADR 006 mantido); gravação por Python no driver, não JDBC (FR-018)
- Caminho quente: Postgres no Azure (caminho principal)
- Banco nas fases seguintes: Postgres Flexible Server no Azure
- Memória da stack local: limites atuais mantidos

## Consequências para as fases seguintes

- **Escrita no serving (V1)**: o Databricks serverless bloqueia DML por Spark JDBC
  (`UNSUPPORTED_DATA_SOURCE_WRITE`). As fases seguintes gravam no serving por Python no driver
  (psycopg), com upsert idempotente; volumes que não caibam no driver precisam ser reavaliados.
- **Leitura do data lake (V2)**: o serverless não aceita configurar `fs.azure.*` na sessão, então a
  leitura por Spark com service principal não funciona. A leitura aprovada usa o SDK Python no
  driver com service principal. A ingestão do histórico em escala precisa considerar esse limite
  (ou um caminho com Unity Catalog / credencial gerenciada, fora do Free Edition).
- **Captura de mudanças (V3)**: Debezium com `pgoutput` e usuário de privilégio mínimo funciona,
  com latência máxima abaixo de 1 s e o `before` completo nos updates. Lição operacional: com o
  conector parado, o slot retém WAL sem limite (chegou a 3,1 GB numa noite). As fases seguintes
  precisam monitorar o atraso do slot, alertar antes de 1 GiB e remover o slot ao desligar a stack.
- **Memória local (V4)**: o pico somado ficou entre 1,8 e 2,2 GiB, bem abaixo de 8 GiB; os limites
  atuais ficam. A máquina do desenvolvedor, porém, travou por falta de memória quando outra stack
  (não relacionada) rodava junto: rodar a stack do projeto sozinha.
- **Rede (sonda)**: a conta do Databricks estava verificada; com ela, o serverless alcançou o
  Postgres e o ADLS. Como os IPs de saída do serverless não são fixos, a gravação no serving exigiu
  janela de acesso amplo; as fases seguintes precisam de uma estratégia para isso.
- **Gratuidade (P3)**: a conta tem a oferta de 12 meses do Postgres B1MS (750 h/mês); a fase usou
  18,26 h de servidor.

## (g) Recursos criados e removidos e custo (FR-013, SC-008)

| Recurso | Tipo | Criado em | Removido em | Custo (US$) |
|---|---|---|---|---|
| azurerm_resource_group.spike | azurerm_resource_group | 2026-12-10T20:16:34Z | 2026-12-11T14:32:20Z | 0.00 |
| random_string.sufixo | random_string | 2026-12-10T20:16:34Z | 2026-12-11T14:32:20Z | 0.00 |
| module.budget.azurerm_consumption_budget_resource_group.this | azurerm_consumption_budget_resource_group | 2026-12-10T20:16:34Z | 2026-12-11T14:32:20Z | 0.00 |
| module.identidade_spike.azuread_application.this | azuread_application | 2026-12-10T20:16:34Z | 2026-12-11T14:32:20Z | 0.00 |
| module.identidade_spike.azuread_application_password.this | azuread_application_password | 2026-12-10T20:16:34Z | 2026-12-11T14:32:20Z | 0.00 |
| module.identidade_spike.azuread_service_principal.this | azuread_service_principal | 2026-12-10T20:16:34Z | 2026-12-11T14:32:20Z | 0.00 |
| module.identidade_spike.azurerm_role_assignment.leitura | azurerm_role_assignment | 2026-12-10T20:16:34Z | 2026-12-11T14:32:20Z | 0.00 |
| module.postgres[0].azurerm_postgresql_flexible_server.this | azurerm_postgresql_flexible_server | 2026-12-10T20:16:34Z | 2026-12-11T14:32:20Z | 0.00 |
| module.postgres[0].azurerm_postgresql_flexible_server_configuration.this["max_replication_slots"] | azurerm_postgresql_flexible_server_configuration | 2026-12-10T20:16:34Z | 2026-12-11T14:32:20Z | 0.00 |
| module.postgres[0].azurerm_postgresql_flexible_server_configuration.this["max_wal_senders"] | azurerm_postgresql_flexible_server_configuration | 2026-12-10T20:16:34Z | 2026-12-11T14:32:20Z | 0.00 |
| module.postgres[0].azurerm_postgresql_flexible_server_configuration.this["require_secure_transport"] | azurerm_postgresql_flexible_server_configuration | 2026-12-10T20:16:34Z | 2026-12-11T14:32:20Z | 0.00 |
| module.postgres[0].azurerm_postgresql_flexible_server_configuration.this["wal_level"] | azurerm_postgresql_flexible_server_configuration | 2026-12-10T20:16:34Z | 2026-12-11T14:32:20Z | 0.00 |
| module.postgres[0].azurerm_postgresql_flexible_server_database.this["oltp"] | azurerm_postgresql_flexible_server_database | 2026-12-10T20:16:34Z | 2026-12-11T14:32:20Z | 0.00 |
| module.postgres[0].azurerm_postgresql_flexible_server_database.this["serving"] | azurerm_postgresql_flexible_server_database | 2026-12-10T20:16:34Z | 2026-12-11T14:32:20Z | 0.00 |
| module.postgres[0].azurerm_postgresql_flexible_server_firewall_rule.ip_local | azurerm_postgresql_flexible_server_firewall_rule | 2026-12-10T20:16:34Z | 2026-12-11T14:32:20Z | 0.00 |
| module.postgres[0].random_password.admin | random_password | 2026-12-10T20:16:34Z | 2026-12-11T14:32:20Z | 0.00 |
| module.postgres[0].random_password.databricks_spike | random_password | 2026-12-10T20:16:34Z | 2026-12-11T14:32:20Z | 0.00 |
| module.postgres[0].random_password.debezium_spike | random_password | 2026-12-10T20:16:34Z | 2026-12-11T14:32:20Z | 0.00 |
| module.storage.azurerm_role_assignment.operador | azurerm_role_assignment | 2026-12-10T20:16:34Z | 2026-12-11T14:32:20Z | 0.00 |
| module.storage.azurerm_storage_account.this | azurerm_storage_account | 2026-12-10T20:16:34Z | 2026-12-11T14:32:20Z | 0.00 |
| module.storage.azurerm_storage_container.spike | azurerm_storage_container | 2026-12-10T20:16:34Z | 2026-12-11T14:32:20Z | 0.00 |
| databricks_secret_scope.spike | databricks_secret_scope | 2026-12-10T20:18:00Z | 2026-12-11T14:25:26Z | 0.00 |
| module.postgres[0].azurerm_postgresql_flexible_server_firewall_rule.acesso_amplo[0] | azurerm_postgresql_flexible_server_firewall_rule | 2026-12-10T20:20:44Z | 2026-12-10T20:24:59Z | 0.00 |
| module.postgres[0].azurerm_postgresql_flexible_server_firewall_rule.acesso_amplo[0] | azurerm_postgresql_flexible_server_firewall_rule | 2026-12-10T20:26:40Z | 2026-12-10T20:31:25Z | 0.00 |

- Horas de servidor de banco somadas: 18.26
- Custo total da fase: menos de R$ 0,01 (leitura provisória em 2026-12-11, antes das 48 h após a
  remoção; coberto pelos créditos da conta e pela oferta gratuita do B1MS). Atualizar se o
  relatório de custos mostrar outro valor depois de 2026-12-13.

Eventos de infraestrutura:

Nenhum.

## (h) Checklist de evidências (FR-015)

| Arquivo | Execução | Revisado em | Resultado |
|---|---|---|---|
| spikes/evidencias/P3-exec1-portal.png | P3-gratuidade-azure#1 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/P3-exec2-portal.png | P3-gratuidade-azure#2 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/V1-exec1-saida-notebook.json | V1-escrita-serving#1 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/V1-exec2-consulta.json | V1-escrita-serving#2 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/V1-exec3-consulta.json | V1-escrita-serving#3 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/V1-exec3-saida-notebook.json | V1-escrita-serving#3 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/V2-exec1-saida-notebook.json | V2-leitura-adls#1 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/V2-exec2-comparacao.json | V2-leitura-adls#2 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/V2-exec3-comparacao.json | V2-leitura-adls#3 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/V2-exec3-saida-notebook.json | V2-leitura-adls#3 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/V3-exec1-eventos.json | V3-cdc-debezium#1 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/V3-exec10-eventos.json | V3-cdc-debezium#10 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/V3-exec10-slot.csv | V3-cdc-debezium#10 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/V3-exec2-eventos.json | V3-cdc-debezium#2 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/V3-exec2-slot.csv | V3-cdc-debezium#2 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/V3-exec3-eventos.json | V3-cdc-debezium#3 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/V3-exec3-slot.csv | V3-cdc-debezium#3 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/V3-exec4-eventos.json | V3-cdc-debezium#4 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/V3-exec4-slot.csv | V3-cdc-debezium#4 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/V3-exec5-eventos.json | V3-cdc-debezium#5 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/V3-exec6-eventos.json | V3-cdc-debezium#6 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/V3-exec7-eventos.json | V3-cdc-debezium#7 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/V3-exec7-slot.csv | V3-cdc-debezium#7 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/V3-exec8-eventos.json | V3-cdc-debezium#8 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/V3-exec8-slot.csv | V3-cdc-debezium#8 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/V3-exec9-eventos.json | V3-cdc-debezium#9 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/V3-exec9-slot.csv | V3-cdc-debezium#9 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/V4-exec1-memoria.csv | V4-memoria-stack#1 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/V4-exec1-picos.json | V4-memoria-stack#1 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/V4-exec2-memoria.csv | V4-memoria-stack#2 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/V4-exec2-picos.json | V4-memoria-stack#2 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/V4-exec3-memoria.csv | V4-memoria-stack#3 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |
| spikes/evidencias/V4-exec3-picos.json | V4-memoria-stack#3 | 2026-12-11 | ok: higienizado, sem nomes de recursos, e-mail ou credenciais |

### Evidências mínimas (FR-021)

Todas presentes.
