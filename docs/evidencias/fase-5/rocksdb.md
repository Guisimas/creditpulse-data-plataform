# Memória do RocksDB: antes e depois

Medido na VM de validação em 28/12/2026, com a carga histórica de 365 dias (29.959 contratos), os 7 jobs no
ar e a memória do contêiner igual nas duas medições.

| | Memtable de 64 MB (padrão) | Memtable de 8 MB |
|---|---|---|
| Trocas de memtable, somando os 42 estados | 55.686 | 410 |
| Gravações paradas à espera de descarga | 34.610 | 31 |
| Pior operador | 6.095 trocas | 61 trocas |
| `concentracao`: janelas diárias calculadas | 29 em ~12 min, sem terminar | 341, com o checkpoint mais longo em 38 s |
| `carteira`: checkpoint mais longo | 99 s | 0,5 s |
| Atraso dos 7 jobs zerado depois de subir | não zerou em 14 min | 2 min 46 s |

As condições não são idênticas: a primeira medição tem ~15 min e inclui 6 min de simulador ligado; a segunda,
~3 min, só com o acúmulo. A diferença de mais de cem vezes nas trocas não vem disso.

O log do RocksDB mostrava a causa em cada gravação:

```text
Flushing column family with oldest memtable entry. Write buffers are using 25260032 bytes out of a total of 22966144.
Stopping writes because we have 2 immutable memtables (waiting for flush), max_write_buffer_number is set to 2
```

São três blocos de 8 MB (`arena_block_size: 8388608`) contra uma cota de 22,9 MB por slot. Decisão em
[ADR 014](../../adr/014-operacao.md), item 17.
