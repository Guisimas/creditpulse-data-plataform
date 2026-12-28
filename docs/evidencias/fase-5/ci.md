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

Falta repetir com o ambiente no ar, sem mudança e com uma mudança inofensiva.
