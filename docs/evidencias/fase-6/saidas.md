# Safra, roll rate, PD e idempotência

Conferido em 31/12/2026, depois da primeira carga (data de referência 05/05/2026).

| Conferência | Resultado | Arquivo |
|---|---|---|
| `make safra-conferir`: três curvas sorteadas (2025-03 pessoal, 2025-04 cartão, 2025-08 cartão) recalculadas por SQL no OLTP | todos os MOBs iguais, a 4 casas | [`safra-conferir.json`](safra-conferir.json) |
| `make roll-rate-conferir`: soma dos percentuais de cada origem, mês e modalidade | 193 grupos, todos com 100,0000 | [`roll-rate-conferir.json`](roll-rate-conferir.json) |
| `make pd-conferir`: versão das notas registrada no Unity Catalog | 1 versão usada, 1 registrada | [`pd-conferir.json`](pd-conferir.json) |
| `make carga-diaria FORCAR=2026-05-05`: repetir o dia, comparando todas as colunas, horários incluídos | nenhuma diferença em 28.543, 408 e 470 linhas | [`idempotencia.json`](idempotencia.json) |

## Safra piorada de propósito (2025-04)

Com as modalidades somadas pelo valor contratado, como na página Safras do Power BI, ela tem o maior over90 em
todos os MOBs a partir do 4 ([`consumo.json`](consumo.json)):

| MOB | 2025-04 | Segunda pior |
|---|---|---|
| 4 | 1,97% | 1,46% (2025-06) |
| 5 | 3,96% | 2,72% (2025-03) |
| 6 | 5,86% | 3,86% (2025-03) |
| 7 | 7,74% | 5,06% (2025-03) |
| 8 a 12 | 9,79% | 6,36% (2025-03) |

Dentro de cada modalidade ela também é a pior, com uma exceção em 27 combinações: no consignado, no MOB 4, a
2025-03 fica acima (0,82% contra 0,40%). A partir do MOB 5 a 2025-04 passa à frente.

## Distribuição do PD

PD médio de 0,0694 em 28.543 contratos. Percentis: 5% em 0,004, 50% em 0,034, 90% em 0,133, 95% em 0,245 e 99% em
0,690.

| Faixa | Contratos | PD médio |
|---|---|---|
| `baixo` (abaixo de 0,05) | 18.437 (64,6%) | 0,021 |
| `medio` (0,05 a 0,20) | 8.374 (29,3%) | 0,089 |
| `alto` (a partir de 0,20) | 1.732 (6,1%) | 0,486 |
