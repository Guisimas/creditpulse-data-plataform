# Transições de faixa de atraso

Rodada 9, em 24/12/2026, na VM de validação (Standard_D4s_v4, brazilsouth), com o ambiente recriado
por `make infra-up` no mesmo dia.

## Testes de cenário

`mvn -B verify` (imagem `maven:3.9-eclipse-temurin-17`, na VM): 136 testes, 0 falhas, 0 erros,
`BUILD SUCCESS`. Log completo em `rodada-9/logs-testes/mvn.log`.

`FaixaAtrasoCenariosTest`, 7 de 7:

| Cenário | Resultado |
|---|---|
| `comecandoEmUmATrintaGeraTresTransicoesNasDatasCertas` | ok |
| `comecandoEmDiaGeraQuatroTransicoes` | ok |
| `umUnicoAlertaCriticoNaEntradaEmMaisDeNoventa` | ok |
| `pagarAAtrasadaVoltaParaEmDia` | ok |
| `fechamentoSemMudancaDeFaixaERetratoNaoGeramEvento` | ok |
| `fechamentoComMilharesDeParcelasNaoGeraTransicaoIntermediaria` | ok |
| `reprocessarGeraOMesmoEventoId` | ok |

O `pytest` da mesma rodada (`rodada-9/logs-testes/pytest-1.log`) passou nos testes de transição de
`flink/tests/test_streaming.py`, entre eles o contrato que cruza 31 dias ao vivo e gera a transição
no tópico e no serving. A suíte completa está em `README.md`, seção Testes.

## Consulta a `serving.transicao_faixa` na nuvem

Fim da janela ao vivo da sessão 1 (125 dias simulados, de 01/01 a 05/05/2026), no Postgres
`psql-creditpulse-ae1bex`:

| Medida | Valor |
|---|---:|
| transições | 21.586 |
| `evento_id` distintos | 21.586 |
| contratos com transição | 9.721 |
| a mesma faixa duas vezes no mesmo dia para o mesmo contrato | 0 |
| alertas FAIXA_ATRASO (CRITICO) | 707 |

Por par de faixas:

| De | Para | Transições |
|---|---|---:|
| em_dia | 1_30 | 9.989 |
| 1_30 | em_dia | 9.046 |
| 1_30 | 31_60 | 917 |
| 31_60 | 61_90 | 711 |
| 61_90 | mais_90 | 707 |
| 31_60 | em_dia | 206 |
| 31_60 | 1_30 | 10 |

Há um alerta CRITICO para cada entrada em mais de 90 dias (707 e 707).

Exemplo de contrato que entra em atraso e passa pelas três faixas (contrato 14806, pessoal):

| De | Para | Dias de atraso | Data de referência |
|---|---|---:|---|
| 1_30 | 31_60 | 31 | 2026-01-01 |
| 31_60 | 61_90 | 61 | 2026-01-31 |
| 61_90 | mais_90 | 91 | 2026-03-02 |

Nenhuma transição veio do retrato. A reconciliação do início da janela terminou às
16:48:56 UTC, e o ao vivo abriu às 16:49:09. A primeira transição tem `processado_em` às 16:49:13.
As 54 transições com data 2025-12-31 são desse dia simulado, retomado pelo modo ao vivo, e foram
processadas entre 16:49:13 e 16:50:12.

## Resultado

Aprovado: os cenários com resultado esperado passam, e na nuvem as transições saem uma vez
por evento, nas datas certas, sem transição do retrato.
