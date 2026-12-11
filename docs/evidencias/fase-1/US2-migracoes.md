# US2 — Migrações no banco `oltp` do Azure

- **Data**: 2026-12-11
- **Servidor**: `psql-creditpulse-kfhab1` (PostgreSQL 16 Flexible Server, B1MS, brazilsouth)
- **Roteiro**: quickstart, passo 3

## Aplicação e reaplicação (FR-012, FR-013)

| Execução | Resultado |
|---|---|
| `make migrate` (1ª) | V001 a V006 aplicadas, cada uma na sua transação; papéis `simulador` e `debezium` com login ativado; saída 0 |
| `make migrate` (2ª) | `migracoes_concluidas` com `aplicadas: 0`; saída 0 |
| `make migrate-status` | V001 a V006 com `situacao: aplicada` (checksums iguais aos arquivos) |

## Conferência do schema e do CDC

Consulta: [consultas/01-migracoes.sql](consultas/01-migracoes.sql), rodada com
`consultas/rodar.py` como administrador.

| Item | Esperado | Obtido |
|---|---|---|
| Tabelas no schema `core` | 7 | 7 |
| Tabelas na publicação `creditpulse_pub` | 7 | 7 |
| `REPLICA IDENTITY` de `contrato` e `parcela` | `f` (FULL) | `f`, `f` |
| Papel `debezium`: replicação e login | t, t | true, true |
| Linhas em `core.produto` | 3 | 3 |
| Migrações registradas | 1 a 6 | 1,2,3,4,5,6 |

## Regras de integridade (SC-004)

As regras são as mesmas do teste local, que roda no Postgres 16 em contêiner:
`db/tests/test_constraints.py`, com recusa e aceite para cada constraint nomeada e cada coluna
obrigatória, e um meta-teste que falha se o banco tiver uma constraint sem caso. Resultado em
2026-12-11: 191 testes passando.
