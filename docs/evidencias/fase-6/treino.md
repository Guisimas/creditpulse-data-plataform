# Treino do modelo de PD

Job `creditpulse-treino-pd` no Databricks Free (serverless), em 31/12/2026, depois de 2 h de sessão ao
vivo. Horários de Brasília.

| Passo | Horário | Resultado |
|---|---|---|
| `make treino-pd` (só o plano) | 22:28 a 22:35 | datas e quantidades abaixo |
| `make treino-pd CONFIRMAR=1`, tentativa 1 | 22:35 a 22:42 | falhou ao registrar a versão |
| `make treino-pd CONFIRMAR=1`, tentativa 2 | 22:47 a 22:54 | versão 1 registrada, com o alias `em_uso` |

O treino leu os 125 dias do data lake: 36.215 contratos, 707.459 parcelas e 255.409 pagamentos.

**Divisão temporal**: treino com os retratos de 31/01 e 28/02/2025 (7.227, 7,3% com evento); teste com os de
31/03 e 30/04/2025 (16.898, 8,6% com evento).

## Resultado no teste

| Medida | Regressão logística (base) | Árvores (candidato) |
|---|---|---|
| AUC | 0,7716 | **0,7937** |
| Gini | 0,5432 | 0,5874 |
| Brier (menor é melhor) | 0,0643 | 0,0617 |
| Erro de calibração (menor é melhor) | 0,0124 | 0,0102 |

O candidato supera a base e foi promovido: `workspace.creditpulse.pd_contrato/1`. As métricas, os
parâmetros e as curvas de calibração estão no experimento `/Shared/creditpulse/pd_contrato` do MLflow; cópia em
[`treino-metricas.json`](treino-metricas.json), com os runs das duas tentativas. Log:
[`logs/treino-job.log`](logs/treino-job.log).

São dados sintéticos, com só duas datas de observação em cada lado: o AUC mostra que o caminho funciona, não
o desempenho numa carteira real.

## A tentativa que falhou

`SCHEMA_DOES_NOT_EXIST: Schema 'workspace.creditpulse' does not exist`, depois do treino inteiro. Só a carga
criava esse schema, e a carga precisa de um modelo em uso. O treino agora cria o schema antes de ler o data
lake, com um teste da ordem. As métricas das duas tentativas são idênticas, como esperado com a semente fixa.
Log: [`logs/treino-tentativa-1.log`](logs/treino-tentativa-1.log).
