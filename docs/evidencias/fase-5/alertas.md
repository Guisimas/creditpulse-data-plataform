# Alertas operacionais provocados

Na VM de validação, em 28/12/2026 (UTC), com o simulador ligado e um alerta por vez. Os horários vêm da API
do Grafana, lida a cada 5 s. Limites em `observability/grafana/alerting/regras.yml`.

| Alerta | Provocação | Início | Disparo | Fim da falha | Normalizou |
|---|---|---|---|---|---|
| Lag alto | job `velocity` parado com savepoint | 20:51:36 | 21:03:20 | 21:03:44 | 21:04:50 |
| DLQ alta | 528 pagamentos inválidos (2,08% dos eventos) em 6 min | 21:07:45 | 21:08:45 | 21:13:45 | 21:18:16 |
| Conector parado | captura parada no caso 1 do [caos](caos.md) | 22:09:29 | 22:11:07 | 22:14:31 | 22:15:03 |

- **Lag.** O `velocity` recebe poucas mensagens: levou ~6 min para juntar 1.000 e mais 5 min acima do limite
  para disparar. No disparo havia 2.110 mensagens. O alerta "Job do Flink fora do ar" chegou antes, às
  20:53:19, como esperado: ele avisa que o job caiu; o de lag, que a fila cresceu. Print: `alerta-lag.png`.
- **DLQ.** Disparou 1 min depois do início, com 0,54%. Cai abaixo do limite quando os eventos ruins saem da
  janela de 5 min: 4 min 31 s depois do último. Print: `alerta-dlq.png`.

## Alertas complementares durante o caos

Não contam para o critério. Horários de 28/12 (UTC), do mesmo histórico do Grafana; o registro foi montado em
29/12. "Pendente" é a condição vista, mas por menos tempo que o exigido para disparar.

| Momento | Checkpoint atrasado | Job do Flink fora do ar |
|---|---|---|
| Fim da sessão nova, antes do caos | disparou 21:34:33, normalizou 21:35:03 | — |
| Caso 1 (falha às 22:09:29) | — | — |
| Caso 2, tentativa das 22:25 (falha às 22:29:11) | pendente, 22:30:04 a 22:30:34 | — |
| Caso 2, tentativa das 22:40 (falha às 22:44:54) | disparou 22:46:01, normalizou 22:46:31 | — |
| `espelho` reiniciando sem parar, pelo [defeito da trava de CPF](caos.md) | disparou 22:50:02, normalizou 22:52:32 | disparou 22:50:37, normalizou 22:51:07 |
| Caso 2 aprovado (falha às 23:00:35) | pendente, 23:01:33 a 23:02:03 | pendente, 23:08:39 a 23:09:09, já no replay de referência |
| Caso 3 (falha às 23:19:38) | — | pendente, 23:20:10 a 23:20:40 |

- Nos casos aprovados, os jobs voltaram antes do prazo dos dois alertas, e nenhum chegou a disparar.
- "Slot crescendo" não disparou: em 5 minutos de captura parada, o slot fica longe de 768 MiB.

## Procedimentos seguidos

- **Lag alto**: `make streaming-status` apontou o `velocity` fora de `RUNNING`; `make streaming-up
  JOBS=velocity` o retomou do savepoint em 8 s, e a fila zerou no primeiro minuto.
- **DLQ crescendo**: o painel mostrou uma regra só, a DQ-02, e `make reprocessar-dlq REGRA=DQ-02` listou as
  mensagens. Uma foi corrigida (`[colunas]`, `valor`) e reenviada: passou pela DQ-02 e parou na DQ-06, porque
  o pagamento é inventado e o contrato dele não existe. O caminho completo, com uma mensagem real voltando ao
  fluxo, foi validado na [fase 3](../fase-3/dlq.md).

## O alerta que disparou à toa

Às 18:41:30, no início das 2 h ao vivo, o "Lag alto" disparou com tudo em dia: o p95 era de 8,9 s, e o painel
mostrava o lag oscilando até 2.200 (`painel-lag-falso.png`). A conta incluía o que chega entre dois
checkpoints, já processado. O quadro "Estado dos alertas" ainda ficava vazio, porque filtrava pela pasta
errada. Os dois foram corrigidos na hora (ADR 014, decisão 18). Das 18:46 às 20:39, o lag ficou perto de
zero e nenhum alerta apareceu.
