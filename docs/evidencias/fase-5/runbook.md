# Incidente resolvido só com o runbook

Em 29/12/2026 (UTC), numa pilha descartável na VM (banco, Kafka, captura e os jobs `validador` e `posicao`), segui
a seção [Schema incompatível](../../runbook.md#schema-incompativel) passo a passo.

| Hora | Passo | Resultado |
|---|---|---|
| 00:07:35 | **Incidente**: uma migração muda `core.proposta.versao_politica` de texto para inteiro | o conector cai em 6 s e não é religado |
| 00:07:39 | `make cdc-status` | tarefa em `FAILED`; o motivo cita o tópico `cdc.core.proposta` |
| 00:07:39 | `make migrate-status` | a última migração é a errada |
| 00:07:40 | `make slot` | slot inativo, 8,6 MB retidos |
| 00:07:40 | migração nova devolve o tipo original | aplicada |
| 00:07:42 | `make down`, `make up`, `make cdc-up ESPERAR=1`, `make streaming-up` | captura e jobs no ar às 00:09:18 |
| 00:09:19 | `make cdc-status` | conector e tarefa em `RUNNING` |
| 00:09:19 | `make contratos-conferir` | sem divergência nos contratos do crédito; a sonda de latência, ausente |
| 00:12:19 | `make reconciliar` | **zero diferença** |

Da falha à captura de volta: 1 min 43 s. Com a reconciliação, menos de 5 min.

- **Ajuste no texto.** A confirmação pedia `contratos-conferir` sem nenhuma divergência. Com o simulador parado, a
  tabela da sonda ainda não tem evento, e o comando a acusa como ausente. O runbook agora diz isso.
- **Tentativa anterior** (00:02): a pilha descartável não subiu os jobs, por faltarem variáveis no `.env` dela.
- **O alerta** desta seção, "Conector parado", foi provocado no [caos](caos.md): a pilha descartável não tem painel.

As outras seções exercitadas estão na tabela do início do runbook.
