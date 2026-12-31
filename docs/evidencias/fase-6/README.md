# Evidências da fase 6: analítico, PD e fluxo de volta

Decisões em [`docs/adr/015-analitico.md`](../../adr/015-analitico.md).

## Critérios

| Critério | Resultado | Evidência |
|---|---|---|
| `safra_mensal`: o over90 de três safras sorteadas bate com o cálculo direto no OLTP | pendente | |
| `roll_rate_mensal`: para cada faixa de origem e mês, os percentuais somam 100% | pendente | |
| A safra piorada de propósito aparece como a pior curva no Power BI | pendente | |
| O modelo de PD supera a regressão logística base no teste temporal, e AUC, Gini e calibração ficam registrados no MLflow | pendente | |
| Toda linha de `pd_contrato` tem `versao_modelo` igual a uma versão registrada no Unity Catalog | pendente | |
| Rodar o job duas vezes para o mesmo dia não muda nenhuma linha do serving | pendente | |
| A carga termina antes das 8h do dia real | pendente | |
| Carga diária atrasada: com o job atrasado de propósito, o alerta do Grafana dispara, e o procedimento do runbook, seguido passo a passo, normaliza a carga | pendente | |
| As páginas Safras, Roll rate e Risco (PD) estão no Power BI, e o endpoint de risco do cliente devolve o PD do dia | pendente | |

## Complementares

| Verificação | Resultado | Evidência |
|---|---|---|
| Nenhuma regra de acesso amplo fica aberta depois de uma carga, com sucesso ou falha, nem por mais de 70 min | pendente | |
| A suíte local e a suíte completa na VM passam, com os testes novos do analítico | pendente | |
