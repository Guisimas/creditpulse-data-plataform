# Painel "Saúde do pipeline" e 2 horas ao vivo

28/12/2026, das 18:34 às 20:39 UTC, na VM de validação (4 vCPU, 16 GB) e no Postgres B1ms. Print do fim da
janela: `painel-2h.png`.

| Indicador | Meta | Medição direta | Painel |
|---|---|---|---|
| Latência ponta a ponta, p95 | < 15 s | **8,4 s** em 3.449.251 amostras (`latencia-e2e.json`) | 8,0 a 8,9 s |
| Captura (Debezium), p95 | < 1 s | conferida à parte, abaixo | 161 a 189 ms |
| Lag do Flink | < 1.000 por 5 min | 0 | 0 a 3 |
| Eventos perdidos | 0 | **0** (`reconciliacao-serving.json`) | 0 |
| Duplicidades | 0 | **0** | 0 |
| API, p95 | < 100 ms | **22,8 ms** em 14.400 chamadas (`api-carga.json`) | 23 a 25 ms |
| Disponibilidade da API | 99% | **100%** | 100% |
| Taxa de DLQ | < 0,5% | 0% | 0% |
| Carga diária | até as 8h | — | "em dia"; a carga só existe na fase 6 |

- **Latência.** Na fase 3 o p95 foi de 14,4 s, com a mesma VM e a mesma carga. A diferença é a memória do
  RocksDB ([`rocksdb.md`](rocksdb.md)).
- **Reconciliação**, com a fonte parada: diferença zero em contratos, saldo por modalidade e status, e nas
  seis tabelas do arquivo (1.342.569 linhas no ADLS, uma por mensagem validada).
- **Captura.** Nas 2 h não houve medição direta ao lado do painel. A comparação foi feita depois, em
  29/12, numa pilha de teste local (Postgres, Redpanda e Kafka Connect em contêineres, sem a nuvem): 60 s com
  o código do `monitor-saude` e o de `make latencia` medindo juntos, cada um com as suas sondas. Os dois deram
  p95 de **172 ms** (tolerância: 100 ms). O teste ficou na suíte (`connect/tests/test_captura.py`).
- **Alertas de crédito**: 779 enviados, nenhum pendente nem falho.

## Observações

- Quando a fonte para, a latência do painel sobe para ~23 s. São os últimos eventos, que esperam as duas
  pausas de 10 s (ADR 014, decisão 10). Com tráfego contínuo não acontece.
- `make reconciliar-serving` falhou na primeira vez (20:43): o roteiro não passava à VM a identidade que lê o
  ADLS. Corrigido, passou às 20:45, sem nova gravação na fonte entre as duas.
- `memoria.json` traz `ok: false`, como na fase 4: a soma dos **limites** (8.960 MiB) passa do teto de 8.192.
  O pico do **uso** somado foi de 5.221 MiB. Nem o teto nem os limites foram mudados.
