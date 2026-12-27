# Evidências da fase 4: consumo (API, Power BI e alertas)

Situação em 27/12/2026: **todos os critérios validados** e ambiente do Azure removido.

Sessão ao vivo de 26/12/2026 (01:17 a 02:17 UTC) na VM de validação (Standard_D4s_v4, 4 vCPU,
16 GB, brazilsouth) e no Postgres B1ms; suíte completa e conferências finais em 27/12/2026.

## Critérios

| Critério | Resultado | Evidência |
|---|---|---|
| API com p95 < 100 ms por 10 min, com o Flink gravando | **aprovado**: 29,0 ms em 12.000 chamadas | [`api.md`](api.md) |
| Disponibilidade da API ≥ 99% | **aprovado**: 100% | [`api.md`](api.md) |
| 401 sem chave ou com chave errada, sem dado | **aprovado**: 8 de 8 casos | [`api.md`](api.md) |
| Respostas iguais ao contrato versionado | **aprovado** | seção Testes |
| Alerta no canal em até 30 s depois de gravado no `serving` | **aprovado com a meta revista** (ADR 013, decisão 9): máximo de 12,6 s | [`alertas.md`](alertas.md) |
| Três reinícios do relay e ≥ 10 reentregas, sem duplicata nem perda | **aprovado**: 3 reinícios, 17 reentregas, 0 duplicata | [`alertas.md`](alertas.md) |
| Nenhum alerta `pendente` ou `enviando` ao fim da sessão | **aprovado** | [`alertas.md`](alertas.md) |
| Nenhum segredo, CPF ou dispositivo completo em logs e evidências | **aprovado** | [`alertas.md`](alertas.md), seção Segurança |
| Tabela de PD vazia, com a chave e os acessos definidos | **aprovado** | [`pd.md`](pd.md) |
| Relatório atualiza sozinho; um pagamento aparece em até 30 s | **aprovado**: cerca de 7 s | [`powerbi.md`](powerbi.md) |
| Over90 do relatório igual à consulta de referência | **aprovado**: diferença zero | [`powerbi.md`](powerbi.md) |
| Custo de centavos por dia além da VM | **aprovado**: R$ 0,44 em 26/12 e R$ 0,05 em 27/12 (parcial) | seção Custo |
| Ambiente removido ao fim | **aprovado** em 27/12 | seção Remoção |

A meta original dos alertas era 30 s desde o commit de origem, e nela a sessão reprovou (p95 de
47,9 s nas rajadas; `alertas-entrega.json`, `ok: false`). O responsável a revisou em 26/12/2026.

## Testes

Suíte completa na VM em 27/12/2026, das 05:17 às 06:13 UTC, com o código atual
([`logs-testes/`](logs-testes/)):

| Comando | Resultado |
|---|---|
| `uv run ruff check .` | sem achados |
| `uv run pytest` (com os lentos) | **867 passaram**, 0 falhas, 0 erros, 0 ignorados (51 min 55 s) |
| `mvn -B verify` em `flink/` | **136 testes**, 0 falhas, `BUILD SUCCESS` |

Fora da VM, `terraform fmt -check` e `terraform test` em `infra/terraform`: 10 de 10. Antes da
sessão ao vivo, o teste de integração do caminho de alertas: 2 de 2
([`logs-sessao/integracao.log`](logs-sessao/integracao.log)). Na máquina do operador, sem Docker,
os testes que sobem contêineres não rodam (357 erros de conexão com o Docker, 454 aprovados); a VM é
a referência.

## Postgres e memória

[`metricas-postgres.json`](metricas-postgres.json), médias por minuto da sessão ao vivo (60 min):

| Métrica | Média | p95 | Máximo |
|---|---:|---:|---:|
| CPU (%) | 16,7 | 22,4 | 24,6 |
| memória (%) | 67,7 | 70,0 | 71,3 |
| IOPS | 13,9 | 18,0 | 21,5 |
| conexões ativas | 22,4 | 23,5 | 24,0 |

Sem gasto de créditos de CPU (mínimo de 32 restantes) e sem fila de disco. A API e a Function não
mudaram o uso medido na fase 3 (CPU média de 16,5%).

[`memoria.json`](memoria.json): o pico da soma dos contêineres foi de **4.319 MiB**, com 59,5 MiB do
relay e 65,6 MiB da API. O arquivo traz **`ok: false`** porque a soma dos **limites** (8.448 MiB)
passa do teto de 8.192 MiB do `make memoria`. É o excesso previsto com `streaming` e `consumo` juntos
(ADR 013, Consequências): o uso real fica na metade do teto, e a pilha inteira só roda na VM de 16 GB.

[`relay-metricas.json`](relay-metricas.json): métricas do relay no fim da sessão (0 falha de
publicação e buffer vazio).

## Tentativas que falharam

| O que falhou | Causa | Solução |
|---|---|---|
| 1ª medição de entrega dos alertas (`ok: false`) | o tempo está no processamento da fase 3, não no envio | meta revista pelo responsável (ADR 013, decisão 9); as duas medições ficam guardadas |
| 1ª execução do `make api-carga` | `DISTINCT` com `ORDER BY random()` na consulta que sorteia os ids | subconsulta e teste com Postgres real ([`api.md`](api.md)) |
| Só 7 reentregas forçadas, e a evidência dizia 10 | havia 7 alertas individuais enviados naquela hora | mais 10 em 27/12 e página corrigida ([`alertas.md`](alertas.md)) |
| `make memoria` com saída 1 | soma dos limites acima do teto | registrado acima; nem o teto nem os limites foram mudados |
| Retomada da pilha pausada com `docker stop`: 2.237 contratos diferentes do `oltp` e 74 ausentes | sem savepoint, os jobs voltam dos offsets confirmados com o estado vazio | sessão nova (`make down`, `up`, `cdc-up`, `streaming-up`), com diferença zero nos saldos ([`reconciliacao-sessao-nova.json`](reconciliacao-sessao-nova.json)); as transições de 07 a 09/03 não são recriadas ([`powerbi.md`](powerbi.md)) |
| Um alerta de rajada ficou `falhou`/`nao_entregue` | o `espelho` não o gravou antes da pausa de 26/12 e o Event Grid desistiu | `make alertas-reenviar ALERTA=...`: `enviado` em menos de 40 s ([`logs-retomada/`](logs-retomada/)) |
| TaskManager encerrado por falta de Metaspace na terceira carga dos jobs | classes de várias cargas no mesmo processo; vazamento não investigado | TaskManager novo e retomada dos savepoints ([`powerbi.md`](powerbi.md)) |
| `make reconciliar-serving` na VM | a parte do arquivo pede login do Azure, que a VM não tem | rodadas só as partes do banco; o arquivo foi validado na fase 3 |

A sessão nova leva cerca de 12 min, de `make up` até o `serving` ficar igual ao `oltp`. Antes disso, os
números da carteira estão incompletos.

## Limitação conhecida

**Com o simulador parado, o job `posicao` não propaga um pagamento isolado para o `serving`.** É uma
pendência técnica para uma fase futura; o job não foi alterado. Observação, causa provável e próximos
passos em [`posicao-simulador-parado.md`](posicao-simulador-parado.md).

## Segurança

- `make segredos`: nenhum achado, na árvore completa da VM. Repetido na máquina do operador depois da
  remoção, com as evidências finais: nenhum achado. As imagens foram conferidas a olho.
- Logs da Function de 26/12 01:00 a 27/12 05:19 UTC (12.703 linhas): 0 com a URL do webhook e 0 com
  CPF.
- CPF formatado nos logs guardados aqui: nenhum.

## Custo

[`custo-remocao.json`](custo-remocao.json), Cost Management API, custo real em BRL, consultado logo
depois da remoção; [`custo.json`](custo.json) é a consulta anterior, com o ambiente pausado. A apuração
tem até 24 h de atraso, então **27/12 ainda pode subir**:

| Resource group | 26/12 | 27/12 (parcial) | Dezembro |
|---|---:|---:|---:|
| rg-creditpulse-validacao (VM, disco, rede) | 53,61 | 22,22 | 246,11 |
| rg-creditpulse (ADLS, Key Vault; o resto na faixa gratuita) | 0,44 | 0,05 | 4,51 |
| **Total** | **54,05** | **22,27** | **250,62** |

Em 27/12 a VM ficou ligada sem uso das 06:13 às 14:54 UTC: a máquina do operador entrou em suspensão
depois do fim da suíte.

## Remoção

Em 27/12/2026, depois da validação do Power BI. `az group list` mostra só `rg-creditpulse-tfstate` e
`NetworkWatcherRG`, e o estado do Terraform ficou vazio.

- A VM e o resource group dela foram apagados na primeira tentativa.
- O primeiro `make infra-down` falhou com `InternalServerError` do Azure ao desfazer o parâmetro
  `wal_level` do Postgres. A segunda execução removeu os 11 recursos restantes. A pilha não tinha sido
  derrubada com `make down` antes de apagar a VM; o slot de replicação ainda existente é uma causa
  possível, não confirmada.
