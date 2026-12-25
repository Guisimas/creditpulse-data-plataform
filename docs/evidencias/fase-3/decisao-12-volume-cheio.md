# Decisão 12 do ADR 012: retrato em volume cheio na máquina local

Reprodução de 14/12/2026, depois das correções da decisão 12: watermark ancorado no relógio,
checkpoint alinhado e um temporizador ativo por chave, com o `DiaSimulado` particionado por balde.

## Como foi rodada

- Pilha descartável dos testes de integração (`flink/tests/conftest.py`): Postgres 16 com
  replicação lógica no lugar do Azure, Redpanda, Connect e Flink 1.20.2 (jobmanager 1.024 MB,
  taskmanager 2.560 MB, 10 slots), num Docker com 7,6 GiB.
- Histórico do tamanho padrão (semente de teste 4242): 20 mil clientes e 30.076 contratos.
- Jobs `validador` (paralelismo 3), `posicao` e `carteira`. O `espelho` ficou fora porque a
  reconciliação não depende dele.
- Uma amostra a cada ~30 s: mensagens por tópico, métricas de cada vértice e a reconciliação
  serving × oltp (`flink.reconciliar`).

## Resultado

| Medida | Valor |
|---|---|
| Eventos de captura do retrato | 831.248 |
| Tempo até a reconciliação com diferença zero | 1.010 s (~17 min) |
| `valido.core.contrato` completo (30.076 de 30.076) | antes de 307 s |
| `dlq.cdc` / `dlq.dominio` | 0 / 0 |
| Reinícios (`validador`, `posicao`, `carteira`) | 0 / 0 / 0 |
| Checkpoints concluídos / com falha | 34 / 0, 14 / 0, 32 / 0 |

Tópicos validados ao fim, iguais aos de captura: cliente 20.426, proposta 45.691, contrato
30.076, parcela 587.401, pagamento 147.289 e calendario_operacional 365.

Depois do validador, o tempo vai para o `estado do contrato` da `posicao`, que roda com
paralelismo 1 e ficou 100% ocupado (CPU) até o fim do retrato, sem contrapressão nem reinício.

## Antes das correções

Mesma pilha e mesmo volume, só com a correção do watermark: `valido.core.contrato` parou em
15.609 de 30.076, sem DLQ. O checkpoint 3 do `validador` ficou pendente sem nenhuma confirmação,
e dois `dia simulado` pararam no `onTimer`, à espera de buffer de rede. Os detalhes estão no ADR
012, decisão 12.
