# Servidor Postgres no Azure durante a medição de latência

Janela: 2026-12-13 02:50–03:20 UTC (30 min), com o simulador ao vivo no ritmo padrão (20
linhas/s de originação, ~2.455 pagamentos e ~143 linhas de fechamento por dia simulado) e a
captura ligada. Fonte: Azure Monitor (`az monitor metrics list`), agregação a cada 5 min.

| Início (UTC) | CPU média % | CPU máx. % | Memória média % | Disco % |
|---|---|---|---|---|
| 02:50 | 11,8 | 13,8 | 63,5 | 13,76 |
| 02:55 | 12,1 | 13,9 | 63,9 | 13,76 |
| 03:00 | 15,1 | 21,9 | 65,3 | 13,77 |
| 03:05 | 16,9 | 18,8 | 65,6 | 13,77 |
| 03:10 | 16,3 | 18,2 | 64,6 | 13,78 |
| 03:15 | 16,8 | 19,9 | 66,0 | 13,78 |

Conclusão: o B1MS aguenta a replicação lógica com a carga real do simulador (premissa da seção 9
do PRD), com CPU máxima de 22% e disco estável.
