# Métricas da carteira (fase 3)

Fórmulas calculadas pelos jobs `posicao` e `carteira` e gravadas no banco `serving`.
Todo valor em dinheiro é decimal exato (`NUMERIC` no Postgres, `BigDecimal`/`DECIMAL` no
Flink), nunca ponto flutuante.

## Por contrato (`serving.posicao_contrato`, job `posicao`)

| Métrica | Fórmula |
|---|---|
| `data_referencia` | último dia fechado do calendário operacional (`core.calendario_operacional`), nunca o relógio real |
| `dias_atraso` | `data_referencia − menor data_vencimento entre as parcelas com status vencida`, com piso 0; 0 sem parcela vencida |
| `faixa_atraso` | `em_dia` (0), `1_30`, `31_60`, `61_90`, `mais_90` (mais de 90 dias) |
| `provisao_estimada` | `saldo_devedor × percentual da faixa`, escala 2, arredondamento `HALF_EVEN` |

Os percentuais ficam em `serving.parametro_provisao` (exemplo: 0,50% / 3% / 10% / 30% / 100%).
Para mudar um percentual, basta um `UPDATE` do administrador. O job relê a tabela a cada fechamento
de dia, e o valor novo vale a partir do fechamento seguinte.

As mudanças de uma mesma transação do banco (mesmo instante de commit) são aplicadas juntas, e a
posição só é recalculada depois do grupo inteiro. Por isso um fechamento que altera milhares de
parcelas não gera estados intermediários.

## Por segmento (`serving.posicao_carteira`, job `carteira`)

Agregado por `modalidade` e `uf`, **só com contratos `ativo`**. Um contrato liquidado ou baixado sai
do agregado com todo o saldo e a provisão, e um segmento sem contrato ativo é apagado.

| Métrica | Fórmula |
|---|---|
| `qtd_contratos` | contratos ativos do segmento |
| `saldo_total` | Σ `saldo_devedor` dos ativos |
| `saldo_em_dia` … `saldo_mais_90` | Σ `saldo_devedor` por faixa; a soma das cinco é igual ao `saldo_total` |
| `over30_pct` | `(saldo_31_60 + saldo_61_90 + saldo_mais_90) / saldo_total`; 0 se o saldo for 0 |
| `over90_pct` | `saldo_mais_90 / saldo_total`; 0 se o saldo for 0 |
| `provisao_total` | Σ `provisao_estimada` dos ativos |

Os percentuais saem com 4 casas (`NUMERIC(7,4)`), e os valores agregados com 2 (`NUMERIC(14,2)`).

## Por cliente (`serving.cliente_features`, job `carteira`)

| Métrica | Fórmula |
|---|---|
| `dias_atraso_max` | maior `dias_atraso` entre os contratos ativos do cliente; 0 sem contrato ativo |
| `saldo_total` | Σ `saldo_devedor` dos contratos ativos |
| `qtd_propostas_24h` | propostas do cliente com `criado_em` nas 24 horas simuladas até a proposta mais recente (janela OVER de tempo de evento) |
| `comprometimento_renda` | Σ `valor_parcela` das parcelas `aberta` ou `vencida` dos contratos ativos ÷ `renda_mensal`; 0 se a renda for 0 |

## Conferência

`make reconciliar-serving` compara, com o simulador parado, a contagem e o saldo dos contratos
ativos por modalidade no `oltp` com a soma de `serving.posicao_carteira`, e a contagem por status
com `serving.posicao_contrato`. A diferença esperada é zero.
