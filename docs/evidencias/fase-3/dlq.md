# Dado ruim vai para a DLQ e o pipeline não para

Rodada 9, sessão 1, em 24/12/2026, na VM de validação. A injeção rodou aos 60 min da janela ao
vivo, com o simulador gerando tráfego normal.

## Injeção (`dlq-injecao.json`, `"ok": true`)

`make injetar-falhas` às 17:49:10 UTC (`execucao_id` `inj-20261224T174910Z`) e
`make conferir-dlq` às 17:54:25 (a espera de ~5 min é o prazo do DQ-06 em tempo de evento):

| Caso | Tópico de origem | DLQ esperada | DLQ e regra encontradas (header) |
|---|---|---|---|
| DQ-01-bytes-aleatorios | cdc.core.pagamento | dlq.cdc | dlq.cdc, DQ-01 |
| DQ-01-magico-errado | cdc.core.pagamento | dlq.cdc | dlq.cdc, DQ-01 |
| DQ-01-schema-inexistente | cdc.core.pagamento | dlq.cdc | dlq.cdc, DQ-01 |
| DQ-02-pagamento-valor-negativo | cdc.core.pagamento | dlq.cdc | dlq.cdc, DQ-02 |
| DQ-02-contrato-saldo-negativo | cdc.core.contrato | dlq.cdc | dlq.cdc, DQ-02 |
| DQ-03-parcela-status-atrasada | cdc.core.parcela | dlq.cdc | dlq.cdc, DQ-03 |
| DQ-03-pagamento-meio-cheque | cdc.core.pagamento | dlq.cdc | dlq.cdc, DQ-03 |
| DQ-04-vencimento-antes-da-contratacao | cdc.core.parcela | dlq.cdc | dlq.cdc, DQ-04 |
| DQ-05-pagamento-maior-que-parcela | cdc.core.pagamento | dlq.cdc | dlq.cdc, DQ-05 |
| DQ-06-parcela-de-contrato-inexistente | cdc.core.parcela | dlq.cdc | dlq.cdc, DQ-06 |
| DOMINIO-severidade-fora-do-enum | (gerado pelo job) | dlq.dominio | pulado: `teste_dominio.ativo = false` |

O caso `DOMINIO` sai como "pulado" por projeto: ele só existe com `[teste_dominio] ativo = true`
em `flink/config/regras.toml`. A `dlq.dominio` ficou com 0
mensagens a sessão toda.

## Reprocessamento

`make reprocessar-dlq REGRA=DQ-06` listou a mensagem (offset 9 da `dlq.cdc`, origem
`cdc.core.parcela`, sem correção). Com `CONFIRMAR=1`, ela foi reenviada às 17:54:27. Como a
parcela continua sem contrato, o `validador` a devolveu à `dlq.cdc` com DQ-06. É a 11ª mensagem
da DLQ no fim da sessão.

## Jobs durante a injeção

| Job | Mesmo id antes, depois e no fim | Estado | Checkpoint antes (17:49) | Depois (17:54) | Fim (18:54) |
|---|---|---|---:|---:|---:|
| validador | sim | RUNNING | 138 | 148 | 268 |
| posicao | sim | RUNNING | 136 | 147 | 266 |
| carteira | sim | RUNNING | 130 | 140 | 259 |
| velocity | sim | RUNNING | 140 | 150 | 270 |
| concentracao | sim | RUNNING | 131 | 142 | 261 |
| espelho | sim | RUNNING | 139 | 149 | 269 |
| arquivamento | sim | RUNNING | 139 | 149 | 269 |

Os checkpoints andaram no ritmo normal (10 em 5 min, um a cada 30 s), e os 7 jobs aparecem com
métricas em todas as 80 amostras de 15 s entre 17:45 e 18:05 (`metricas-janela.json`). O status
(`status-antes-injecao.json`, `status-pos-injecao.json`, `status-fim-ao-vivo.json`) não guarda a
contagem de reinícios do Flink, e os jobs foram cancelados no `make down` da sessão 2. Por isso, a
ausência de reinício vem do id, do estado e da sequência de checkpoints, e não de um contador.

## Taxa de DLQ

- Sem injeção: 0 mensagens na `dlq.cdc` e na `dlq.dominio` até a injeção (status de 17:25 e
  17:43) e nenhuma fora das 11 da injeção e do reprocessamento até o fim da sessão.
- Com a injeção, a taxa da sessão é de 11 em 1.324.654 eventos arquivados
  (`reconciliacao-sessao1-fim.json`, retrato + ao vivo), ou 0,0008%. A meta é abaixo de 0,5%.

A reconciliação do fim da sessão continuou com diferença zero depois da injeção (ver
`arquivo.md`).

## Resultado

Roteamento aprovado: cada mensagem malformada caiu na `dlq.cdc` com o código certo da regra nos
headers (`flink/falhas.py` lê a regra dos headers), e o pipeline não parou.

Taxa de DLQ aprovada: taxa de 0% sem injeção e de 0,0008% com ela.
