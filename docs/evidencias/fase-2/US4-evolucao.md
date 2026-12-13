# US4 — Coluna nova no banco sem parar a captura (SC-006)

Com a captura ligada e o simulador ao vivo, `make migrate` aplicou a V008
(`core.proposta.versao_politica VARCHAR(20) NULL`) em 93 ms, às 04:07:30 UTC.

| Momento | Versões de `cdc.core.proposta-value` | Conector |
|---|---|---|
| antes da V008 | 1 | `RUNNING` (tarefa `RUNNING`) |
| ~8 s depois | 1, 2 | `RUNNING` (tarefa `RUNNING`) |
| fim do simulador (7 min depois) | 1, 2 | `RUNNING` (tarefa `RUNNING`), 0 falhas |

- Exatamente uma versão nova, aceita pelo registro com a regra `BACKWARD`.
- O campo novo veio opcional: `"versao_politica": ["null", "string"]`, `default: null`.
- Reconciliação depois da migração: diferença 0 nas 6 tabelas →
  [`v008-reconciliacao.json`](v008-reconciliacao.json).
- Na mesma sessão, `make contratos-exportar` gravou os 16 contratos de captura em
  `contracts/cdc/` (o de `proposta` já com a coluna nova) e `make contratos-conferir` confirmou
  os 16 iguais ao registro.
