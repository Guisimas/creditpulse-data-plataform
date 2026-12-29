# Replay

Na VM de validação, em 28/12/2026 (UTC), com a fonte parada. Os três partem do ponto guardado às 23:34:46, releem
10.373 mensagens e são comparados, linha a linha, com o `serving` de antes.

| Replay | Pedido | Duração | Diferenças | Mensagens novas no Discord |
|---|---|---|---|---|
| Por offset | `valido.core.parcela:0:279150` | 3 min 31 s | **0** | **0** |
| Por data | `2026-12-28T23:36:26Z` | 3 min 10 s | **0** | **0** |
| Repetido, mesmo offset | o do primeiro | 3 min 25 s | **0** | **0** |

- **O que foi comparado:** 40.746 posições, 81 segmentos, 27.786 clientes, 37.961 transições e 1.248 alertas
  (`replay-offset.json`, `replay-data.json`, `replay-repetido.json`). Ficam fora só os horários de gravação e
  os campos do envio.
- **Discord.** Antes e depois: 1.248 alertas enviados com 1.248 tentativas, 214 resumos, último envio às 23:38:13.
- **Pedido recusado.** A primeira tentativa usou um offset de `valido.core.pagamento`. O comando recusou antes de
  mexer em qualquer coisa, porque nenhum job do replay lê esse tópico: o saldo vem das parcelas.
