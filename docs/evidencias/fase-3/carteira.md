# Carteira em tempo real depois do retrato

Ambiente novo no Azure (`make infra-up` em 14/12/2026, sem a VM de validação; a stack local roda
nesta máquina, decisão 9 do ADR 012). Histórico de 12 meses carregado por `make seed`.

## Linha do tempo (UTC, 14/12/2026)

| Passo | Início | Fim | Duração |
|---|---|---|---|
| `make seed` (Postgres no Azure) | 20:05:47 | 20:10:08 | 4 min 21 s |
| `make cdc-up ESPERAR=1` (retrato do Debezium) | 20:13:19 | 20:13:46 | 20,6 s |
| `make streaming-up` (7 jobs submetidos) | 20:13:46 | 20:15:08 | 1 min 22 s |
| retrato processado pelo Flink (atraso de consumo zero em todos os grupos) | 20:15:08 | ~20:41 | ~26 min |
| `make reconciliar-serving` | 20:31:25 | 20:41:57 | — |

A primeira chamada de `make reconciliar-serving` (20:15:14) esperou os 900 s de limite e saiu com
erro: `flink-concentracao` ainda tinha 16.544 mensagens de atraso e `flink-carteira` 5.269. Os
outros cinco grupos já estavam em zero. A segunda chamada, feita logo em seguida, esperou o
atraso zerar e reconciliou. O gargalo é o job `concentracao`: os dois joins regulares
(contrato × cliente × produto) ficaram com ~45% do tempo em contrapressão, e o checkpoint 2 levou
447 s (ver a seção "Observação" abaixo).

## Reconciliação (`reconciliacao-sessao1.json`, `"ok": true`)

Por modalidade (contratos ativos):

| Modalidade | Qtd. oltp | Qtd. serving | Saldo oltp | Saldo serving | Diferença |
|---|---:|---:|---:|---:|---:|
| cartão | 8.052 | 8.052 | 14.758.482,77 | 14.758.482,77 | 0 / 0,00 |
| consignado | 7.419 | 7.419 | 96.833.765,80 | 96.833.765,80 | 0 / 0,00 |
| pessoal | 11.116 | 11.116 | 92.883.327,61 | 92.883.327,61 | 0 / 0,00 |

Por status: ativo 26.587, liquidado 2.630 e baixado como prejuízo 626, iguais nos dois lados.
Duplicidades em `posicao_contrato`, `transicao_faixa` e `alerta`: 0.

Arquivo (linhas gravadas × mensagens validadas): cliente 20.456, proposta 45.555, contrato 29.843,
parcela 582.840, pagamento 145.943 e calendário 365, todos com diferença 0.

## Observação

O job `concentracao` é o último a alcançar o fim do retrato. Ele não atrasa a carteira (que vem
de `posicao` e `carteira`), mas atrasa o "atraso zero" global que a reconciliação espera. Fica
registrado no ADR 012 como ponto de desempenho para a fase 5.
