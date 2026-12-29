# Plano do Terraform no CI

Medido em 28/12/2026, no PR da fase 5 (execução 52320552620, job `plano`, commit `cd65f7c`), sem
ambiente criado.

## Identidade

`sp-creditpulse-ci`, criada por `infra/bootstrap` (5 recursos criados, nenhum alterado).

| Conferência | Resultado |
|---|---|
| Senhas ou certificados | nenhum: o acesso é por token de curta duração do GitHub |
| Origens aceitas | PR deste repositório e a `main` |
| Papéis no Azure | um: leitura de blobs, só no contêiner do state, com condição |
| Permissões no diretório | nenhuma |

## Plano

O job terminou com sucesso: 59 recursos a criar, o esperado sem ambiente no ar. O log mostra só a ação
e o endereço de cada recurso. Procurei nele o id da assinatura, o do tenant, o da identidade e o nome da
conta de armazenamento: nenhum aparece.

## O que a identidade não consegue fazer

O próprio job tenta e falha se alguma tentativa passar:

| Tentativa | Resultado |
|---|---|
| gravar no contêiner do state | recusado |
| ler o state do `infra/bootstrap` | recusado |
| ler uma versão antiga do state | recusado |

## Com o ambiente no ar

Três execuções do job, com o ambiente ligado. O cofre continuou fechado para o CI: o plano só lê o state.

| Execução | Situação | Plano | Recusas |
|---|---|---|---|
| 52343419215 (`997e4c7`) | sem mudança | 1 a alterar: a Function | as três |
| 52344003615 (`e5fe3b7`) | sem mudança | nenhuma alteração; a Function em "regravar sem efeito" | as três |
| 52344428280 (`b5b7395`) | etiqueta nova no resource group | 1 a alterar: `azurerm_resource_group.this` | as três |

A etiqueta foi desfeita no commit seguinte (`f7791d7`) e nunca foi aplicada.

A primeira execução mostrou um defeito: sem mudança nenhuma, a Function aparecia como alterada. O provider
nunca devolve o `AzureWebJobsStorage`, que o módulo deixa vazio de propósito, e todo plano o vê como novo. O
resumo separa agora esse caso exato; qualquer outra diferença na Function continua em "alterar".

Procurei nos logs o id da assinatura, o IP e o e-mail do operador: nenhum aparece.

## Com o ambiente removido

Execução 52442519175 (`2248bed`), em 29/12/2026: 59 recursos a criar, nenhum a alterar ou apagar, e as três
recusas. Nenhum dado sensível no log.

## Falhas externas

O site da Confluent, de onde vem o conversor Avro, falhou em duas rodadas e reprovou testes sem relação com ele. O
arquivo passou a ficar no cache do CI.
