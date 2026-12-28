# Evidências da fase 5: operação de produção

Situação em 28/12/2026: **em andamento, nenhum critério validado ainda.** As causas das duas pendências
do Flink foram confirmadas no Azure; faltam a correção e a nova medição. Decisões em
[`docs/adr/014-operacao.md`](../../adr/014-operacao.md).

## Critérios

| Critério | Resultado | Evidência |
|---|---|---|
| Job `posicao`: depois de pelo menos 20 min sem tráfego e com o simulador parado, um pagamento isolado chega ao `serving` sem esperar o TCP desistir. Causa reproduzida e confirmada antes da correção, e latência medida de novo depois dela. Vale também para `carteira` e `espelho` | causa confirmada, correção pendente | [`pagamento-isolado.md`](pagamento-isolado.md) |
| Flink: recarregar os sete jobs pelo menos cinco vezes no mesmo TaskManager não o derruba por falta de Metaspace. Vazamento de classes investigado antes de aumentar o limite | causa confirmada, correção pendente | [`metaspace.md`](metaspace.md) |
| Discord: o CPF mascarado aparece com todos os asteriscos, sem virar negrito, com teste da mensagem | pendente | |
| O painel "Saúde do pipeline" mostra todos os indicadores previstos | pendente | |
| Os quatro alertas operacionais estão configurados, e três disparam quando provocados de propósito: lag, conector do Debezium parado e DLQ. O de carga diária atrasada é testado na fase 6 | pendente | |
| Teste de caos 1: Debezium parado por 5 minutos → sem perda nem duplicidade | pendente | |
| Teste de caos 2: TaskManager do Flink derrubado no meio de uma janela → o job retoma do checkpoint e o `serving` fica igual ao de uma execução sem falha | pendente | |
| Teste de caos 3: Postgres do Azure reiniciado → o pipeline se recupera sozinho, sem intervenção manual | pendente | |
| Replay: reprocessar a partir de um offset ou data reconstrói o `serving` com o mesmo resultado | pendente | |
| O runbook cobre quatro cenários: lag alto, schema incompatível, DLQ crescendo e carga diária atrasada. O procedimento da carga diária é escrito nesta fase e testado na fase 6 | pendente | |
| O CI roda lint, testes unitários, testes de integração com Testcontainers, checagem de contratos e `terraform plan` | pendente | |

## Sessão de diagnóstico (28/12/2026)

Uma sessão curta no Azure, com o código da fase 4, só para confirmar as causas. O ambiente foi removido
no fim. Tentativas que falharam ao criar o ambiente:

1. A conexão caiu quando o Terraform pegava a trava do estado, e nada foi criado. A trava ficou presa
   e foi solta à mão, depois de conferir que nenhum Terraform rodava.
2. Os recursos foram criados, mas a saída `storage_por_identidade` do módulo da função falhou com
   `Invalid index`: a configuração do aplicativo ainda não tinha a chave. Repetir o comando resolveu.

O custo do dia ainda não estava apurado: `custo-diagnostico-parcial.json`. As métricas do Postgres
estão em `metricas-postgres-diagnostico.json`.
