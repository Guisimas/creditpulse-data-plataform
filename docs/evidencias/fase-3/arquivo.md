# Arquivo no ADLS e segunda sessão

Rodada 9, em 24/12/2026, na VM de validação. Conta `stcpdlae1bex`, container
`bronze`, prefixo `historico/cdc/<tabela>/data=<dia simulado>/`, em Parquet com snappy, gravado
pelo job `arquivamento` com o service principal do Flink.

## Fim da sessão 1 (`reconciliacao-sessao1-fim.json` e `arquivo-sessao1.json`, `"ok": true`)

Com o simulador parado (ele termina no fim do passo 3), às 19:19 UTC. A primeira tentativa, às
18:59, esperou os 900 s e falhou por um defeito na medida do atraso do `espelho` (marcadores de
transação; ADR 012, decisão 19). Corrigida a medida, a reconciliação passou em ~2 min, sem mudar
nenhum dado. Os logs das duas tentativas estão em `rodada-9/logs-sessao2-tentativa1/` e
`rodada-9/logs-sessao2/`.

Carteira (contratos ativos), serving × oltp:

| Modalidade | Qtd. oltp | Qtd. serving | Saldo oltp | Saldo serving | Diferença |
|---|---:|---:|---:|---:|---:|
| cartão | 7.456 | 7.456 | 11.995.401,18 | 11.995.401,18 | 0 / 0,00 |
| consignado | 8.728 | 8.728 | 102.497.429,67 | 102.497.429,67 | 0 / 0,00 |
| pessoal | 12.230 | 12.230 | 92.473.695,92 | 92.473.695,92 | 0 / 0,00 |

Por status: ativo 28.414, liquidado 6.121 e baixado como prejuízo 1.515, iguais nos dois lados.
Duplicidades em `posicao_contrato`, `transicao_faixa` e `alerta`: 0.

Arquivo da sessão 1 (linhas no ADLS com o `sessao_id` da sessão × mensagens dos tópicos
`valido.core.*`):

| Tabela | Linhas no ADLS | Mensagens validadas | Diferença |
|---|---:|---:|---:|
| cliente | 24.705 | 24.705 | 0 |
| proposta | 64.373 | 64.373 | 0 |
| contrato | 148.937 | 148.937 | 0 |
| parcela | 831.699 | 831.699 | 0 |
| pagamento | 254.450 | 254.450 | 0 |
| calendario_operacional | 490 | 490 | 0 |

## Partições (`arquivo-particoes.json`)

Listadas pela VM, com o service principal do Flink, durante o retrato da sessão 2:

| Tabela | Partições | Primeira | Última | Com `_SUCCESS` | Arquivos Parquet | MiB |
|---|---:|---|---|---:|---:|---:|
| cliente | 126 | data=2026-01-01 | data=2026-05-06 | 125 | 383 | 3,2 |
| proposta | 126 | data=2026-01-01 | data=2026-05-06 | 125 | 381 | 6,4 |
| contrato | 126 | data=2026-01-01 | data=2026-05-06 | 125 | 384 | 7,5 |
| parcela | 126 | data=2026-01-01 | data=2026-05-06 | 125 | 384 | 18,5 |
| pagamento | 126 | data=2026-01-01 | data=2026-05-06 | 125 | 384 | 18,3 |
| calendario_operacional | 126 | data=2026-01-01 | data=2026-05-06 | 125 | 133 | 0,4 |

- A partição é o dia simulado do evento. O retrato da sessão 1 cai em `data=2026-01-01`, o dia
  simulado da captura: na tabela `calendario_operacional`, essa pasta tem as 365 linhas do retrato
  (`op = r`) e a linha do dia (`op = c`), e `data=2026-01-02` tem só a do dia.
- Os 125 dias ao vivo (01/01 a 05/05/2026) têm `_SUCCESS` em todas as tabelas.
- `data=2026-05-06` é o dia aberto quando o simulador parou, onde caiu o retrato da sessão 2. Ela
  ainda não tinha `_SUCCESS`: o commit da partição espera o watermark passar do fim do dia, e
  sem tráfego ao vivo o dia não fecha.

## Segunda sessão (`reconciliacao-sessao2.json`, `"ok": true`)

`make down` (remove jobs, conector, slot e estado) às 19:20, e depois `make up`,
`make cdc-up ESPERAR=1` e `make streaming-up`, sem savepoint. Reconciliada às 19:33, depois do
retrato:

- serving com os mesmos valores do fim da sessão 1 nas três modalidades e nos três status
  (diferença 0 e 0,00) e 0 duplicidades;
- nenhuma transição nova vinda do retrato: `serving.transicao_faixa` continuou com 21.586 linhas,
  a última processada às 18:54:13, antes da sessão 2, e nenhum alerta novo (741);
- arquivo do retrato da sessão 2, com o `sessao_id` novo: cliente 24.705, proposta 54.964,
  contrato 36.050, parcela 705.194, pagamento 254.450 e calendário 490 linhas, todas iguais às
  mensagens validadas.

## Resultado

Reconciliação aprovada na primeira e na segunda sessão (diferença zero e nenhuma duplicidade). Arquivo
aprovado: Parquet particionado por tabela e dia no ADLS, com as linhas iguais às mensagens
validadas. Segunda sessão aprovada: a segunda sessão reconstrói o mesmo serving sem transição nova.
