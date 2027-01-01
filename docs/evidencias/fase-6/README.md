# Evidências da fase 6: analítico, PD e fluxo de volta

Validada no Azure e no Databricks Free em 31/12/2026 e 01/01/2027. Decisões em
[`docs/adr/015-analitico.md`](../../adr/015-analitico.md).

## Critérios

| Critério | Resultado | Evidência |
|---|---|---|
| `safra_mensal`: o over90 de três safras sorteadas bate com o cálculo direto no OLTP | aprovado: todos os MOBs iguais, a 4 casas, em dois sorteios | [`saidas.md`](saidas.md), [`carga-agendada.md`](carga-agendada.md) |
| `roll_rate_mensal`: para cada faixa de origem e mês, os percentuais somam 100% | aprovado: 193 grupos, todos com 100,0000 | [`roll-rate-conferir.json`](roll-rate-conferir.json) |
| A safra piorada de propósito aparece como a pior curva no Power BI | aprovado: a 2025-04 é a curva mais alta na página Safras (9,79% no MOB 8, contra 6,36% da segunda) | [`safras.png`](../../../powerbi/prints/safras.png), [`saidas.md`](saidas.md) |
| O modelo de PD supera a regressão logística base no teste temporal, e AUC, Gini e calibração ficam registrados no MLflow | aprovado: AUC de 0,7937 contra 0,7716 | [`treino.md`](treino.md) |
| Toda linha de `pd_contrato` tem `versao_modelo` igual a uma versão registrada no Unity Catalog | aprovado: uma versão usada, a mesma registrada | [`pd-conferir.json`](pd-conferir.json) |
| Rodar o job duas vezes para o mesmo dia não muda nenhuma linha do serving | aprovado: nenhuma diferença em 28.543, 408 e 470 linhas | [`idempotencia.json`](idempotencia.json) |
| A carga termina antes das 8h do dia real | aprovado: concluída às 00:08, pelo `cron`. O teste foi às 00:05, e não às 05:00 do projeto | [`carga-agendada.md`](carga-agendada.md) |
| Carga diária atrasada: com o job atrasado de propósito, o alerta do Grafana dispara, e o procedimento do runbook, seguido passo a passo, normaliza a carga | aprovado: normalizada 7 min 11 s depois do comando | [`carga-atrasada.md`](carga-atrasada.md) |
| As páginas Safras, Roll rate e Risco (PD) estão no Power BI, e o endpoint de risco do cliente devolve o PD do dia | aprovado: três páginas montadas, e o endpoint devolve a nota do `serving` | [`safras.png`](../../../powerbi/prints/safras.png), [`roll-rate.png`](../../../powerbi/prints/roll-rate.png), [`risco.png`](../../../powerbi/prints/risco.png), [`consumo.md`](consumo.md) |

## Complementares

| Verificação | Resultado | Evidência |
|---|---|---|
| Nenhuma regra de acesso amplo fica aberta depois de uma carga, com sucesso ou falha, nem por mais de 70 min | aprovado: no máximo 401 s aberta, e nenhuma restante no servidor | [`carga-atrasada.md`](carga-atrasada.md), [`carga-agendada.md`](carga-agendada.md) |
| A suíte local e a suíte completa na VM passam, com os testes novos do analítico | aprovado: nenhuma falha em aberto; as que houve estão em "Tentativas que falharam nos testes" | [`logs-testes/`](logs-testes/) |

## Validação completa

| Medida | Resultado |
|---|---|
| Latência ponta a ponta em 2 h ao vivo, p95 | 8,9 s (meta: 15 s; [`latencia-e2e.json`](latencia-e2e.json)) |
| Arquivo no data lake contra as mensagens dos tópicos | zero diferença ([`arquivo-conferir.json`](arquivo-conferir.json)) |
| CPU média do Postgres B1ms nas 2 h | 15,7% ([`metricas-postgres.json`](metricas-postgres.json)) |
| Memória usada pelos contêineres, pico | 5.076 MiB ([`memoria.json`](memoria.json)) |
| API sob carga, p95 | 22,4 ms, com 12.000 respostas 200 ([`api-carga.json`](api-carga.json)) |
| Testes na VM | 790 sem contêiner, 519 de integração e 160 do Maven |
| Custo | ainda não apurado pela Azure no dia da remoção ([`custo.json`](custo.json)). Estimativa: cerca de R$ 19, pelas 8 h 40 min de VM |

O ambiente e a VM foram removidos em 01/01/2027. O passo a passo com horários (UTC) está em [`progresso.log`](progresso.log).

## Defeitos encontrados e corrigidos

| Defeito | Efeito | Correção |
|---|---|---|
| O treino não criava o schema do modelo | o primeiro treino num workspace novo falhava no registro | o treino cria o schema ([`treino.md`](treino.md)) |
| A `posicao` descartava a parcela que chegava atrasada | o comprometimento de renda ficava menor; 2 de 1.609 clientes numa execução do CI | a repetição passa a ser reconhecida só pela versão do registro (ADR 014, decisão 12). Na nuvem, os 24.987 clientes batiam com o OLTP antes da correção |
| A thread de limpeza do driver do Postgres segurava um job encerrado | o teste da recarga reprovava conforme o tempo da recarga, sem acúmulo | prazo da thread de 30 s para 1 s (ADR 014, decisão 11) |
| O painel mostrava dois estados da última carga ao mesmo tempo | leitura confusa durante uma carga | a consulta passa a ser instantânea |

## Tentativas que falharam nos testes

- **Testes do analítico sem Java** ([log](logs-testes/unitarios-tentativa-1.log)): 750 passaram e 40 deram erro,
  porque a VM não tinha o Java 17. Com ele instalado, os testes do analítico foram refeitos inteiros e passaram.
- **Integração interrompida** de propósito, para rodar já com a correção da `posicao`.
- **Recarga, tentativa 1** ([log](logs-testes/recarga-tentativa-1.log)): +11,9% de Metaspace da segunda para a última
  carga. As medidas alternavam entre dois patamares: 160,5 e 163,7 MB com 7 carregadores de classes, e 177,8, 178,4
  e 179,6 MB com 8.
- **Recarga, tentativa 2**: parada no começo, porque as duas opções da JVM chegaram coladas numa só.
- **Recarga, tentativa 3** ([log](logs-testes/recarga.log)): passou, com 7 carregadores em todas as cargas e +2,2% da
  segunda para a última (160,6 para 164,1 MB), no mesmo limite de 5%.

**Exceção mantida:** a soma dos limites de memória dos contêineres (8.960 MiB) passa do teto de 8.192, como nas fases
4 e 5. O uso real fica abaixo dele.
