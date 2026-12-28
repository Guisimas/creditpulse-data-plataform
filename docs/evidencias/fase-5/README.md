# Evidências da fase 5: operação de produção

Situação em 27/12/2026: **em andamento, nenhum critério validado ainda.** Decisões em
[`docs/adr/014-operacao.md`](../../adr/014-operacao.md).

## Critérios

| Critério | Resultado | Evidência |
|---|---|---|
| Job `posicao`: depois de pelo menos 20 min sem tráfego e com o simulador parado, um pagamento isolado chega ao `serving` sem esperar o TCP desistir. Causa reproduzida e confirmada antes da correção, e latência medida de novo depois dela. Vale também para `carteira` e `espelho` | pendente | |
| Flink: recarregar os sete jobs pelo menos cinco vezes no mesmo TaskManager não o derruba por falta de Metaspace. Vazamento de classes investigado antes de aumentar o limite | pendente | |
| Discord: o CPF mascarado aparece com todos os asteriscos, sem virar negrito, com teste da mensagem | pendente | |
| O painel "Saúde do pipeline" mostra todos os indicadores previstos | pendente | |
| Os quatro alertas operacionais estão configurados, e três disparam quando provocados de propósito: lag, conector do Debezium parado e DLQ. O de carga diária atrasada é testado na fase 6 | pendente | |
| Teste de caos 1: Debezium parado por 5 minutos → sem perda nem duplicidade | pendente | |
| Teste de caos 2: TaskManager do Flink derrubado no meio de uma janela → o job retoma do checkpoint e o `serving` fica igual ao de uma execução sem falha | pendente | |
| Teste de caos 3: Postgres do Azure reiniciado → o pipeline se recupera sozinho, sem intervenção manual | pendente | |
| Replay: reprocessar a partir de um offset ou data reconstrói o `serving` com o mesmo resultado | pendente | |
| O runbook cobre quatro cenários: lag alto, schema incompatível, DLQ crescendo e carga diária atrasada. O procedimento da carga diária é escrito nesta fase e testado na fase 6 | pendente | |
| O CI roda lint, testes unitários, testes de integração com Testcontainers, checagem de contratos e `terraform plan` | pendente | |
