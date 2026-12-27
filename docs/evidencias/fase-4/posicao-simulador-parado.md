# Limitação conhecida: pagamento isolado com o simulador parado

**Com o simulador parado, o job `posicao` não propaga um pagamento isolado para o `serving`.** É uma
pendência técnica para uma fase futura. Nada foi alterado nos jobs nesta fase.

## O que foi observado (26/12/2026, UTC)

O simulador estava parado desde 02:42, e os jobs, no ar e sem tráfego, havia mais de 20 h.

| Hora | Fato |
|---|---|
| 23:19:03 | `make pagamento-marcado CONTRATO=1154` grava o pagamento no `oltp`; o saldo do contrato cai de R$ 5.118,35 para R$ 4.833,96 (segmento pessoal/RR) |
| ~23:20 | a captura e o `validador` já receberam o evento com o saldo novo |
| 23:23:30 | o `posicao` ainda não gravou o saldo novo. O watermark de uma das três subtarefas do estado do contrato está parado em 23:18:10; o das outras duas segue o relógio |
| ~23:34 | o simulador volta a rodar ao vivo |
| 23:34:33 | o `carteira` registra `JDBC executeBatch error`: `An I/O error occurred while sending to the backend` |
| 23:34:35 | `serving.posicao_contrato` recebe o saldo novo, R$ 4.833,96 |
| 23:34:38 a 23:36:38 | três fechamentos de dia no `oltp`; nenhum chega ao `serving` até a parada da pilha, às 23:48 |
| 23:35:55 | um alerta de rajada sai no tópico; o `espelho` também não o grava até a parada |

O pagamento esperou 15 min 32 s. Nada se perdeu no `oltp` nem nos tópicos.

## Causa provável

Conexão JDBC ociosa com o Postgres derrubada em silêncio no caminho de rede. O primeiro comando
depois da ociosidade fica preso até o TCP desistir, o que leva cerca de 15 min no Linux
(`tcp_retries2 = 15`, conferido na VM). Só então o driver devolve o erro, reconecta e grava.

- A favor: a espera medida é quase igual a esse tempo; o erro de E/S aparece no mesmo instante em que
  o saldo é gravado; o comportamento atinge também o `carteira` e o `espelho`, que têm conexões
  próprias; a URL do JDBC (`SinkJdbc.java`) não define `socketTimeout` nem `tcpKeepAlive`.
- O watermark parado de uma só subtarefa seria efeito, não causa: a gravação roda na mesma cadeia
  do estado do contrato, e a subtarefa presa na gravação não avança.
- Falta: reproduzir de forma isolada. Por isso a causa é provável, e não confirmada.

## Efeito

- Com fluxo contínuo as conexões não ficam ociosas, e não há impacto observado: a latência ao vivo
  é a medida na fase 3 (p95 de 14,4 s).
- **Religar o simulador depois de uma pausa longa não basta**: a primeira gravação de cada conexão
  ainda pode esperar até ~15 min. Antes de medir, reiniciar os jobs
  (`make streaming-down && make streaming-up`), que retomam do savepoint com conexões novas.
- `make pagamento-marcado` só serve para medir a atualização do relatório com o simulador ligado e o
  fluxo já chegando ao `serving`.

## Para a fase futura

1. Reproduzir: pilha sem tráfego por mais de 10 min, um único pagamento, e medir o tempo até
   `serving.posicao_contrato`, observando o socket e o watermark por subtarefa.
2. Se confirmado, avaliar `tcpKeepAlive` e `socketTimeout` na URL do JDBC, ou validar a conexão antes
   de gravar depois de um tempo ociosa.
3. Repetir a medição de latência da fase 3 depois da correção.
