# Pagamento isolado depois de um período sem tráfego

**Causa confirmada: conexões JDBC ociosas, cortadas em silêncio no caminho até o Postgres.** Além de
atrasar a gravação em cerca de 17 min, o problema **perde a transição de faixa** do pagamento, o que
não se sabia na fase 4.

## Antes da correção (28/12/2026, UTC)

Ambiente no Azure e VM de validação, com o código dos jobs da fase 4. Simulador parado desde 06:05,
sete jobs em RUNNING sem reinício e última gravação no `serving` pelo menos 21 min antes. Medição por
`make pagamento-isolado`: um pagamento quita a parcela mais antiga do contrato 7786 e muda a faixa
dele de `mais_90` para `61_90`.

| Hora | Fato |
|---|---|
| 06:35:38 | commit do pagamento no `oltp` |
| 06:36:08 | evento em `valido.core.*` |
| 06:36:38,6 | o `posicao` calcula a posição, escreve em `interno.posicao_contrato` e emite a transição de faixa numa transação do Kafka |
| 06:36:41 | três conexões com o banco já retransmitem, sem resposta: 929, 148 e 274 bytes sem confirmação. O último dado recebido nelas tem de 22 a 27 min |
| 06:36:50 | começa o checkpoint 66 do `posicao`, que fica preso atrás da gravação |
| 06:40 a 06:52 | o watermark de uma das três subtarefas do `posicao` fica parado; o das outras duas avança |
| ~06:46:50 | vencem os 600 s da transação aberta pelo `posicao` |
| 06:50:27 | 15ª retransmissão, o limite do sistema (`tcp_retries2 = 15`) |
| 06:52:28,9 | `JDBC executeBatch error` nos dois sinks do `carteira` |
| 06:52:29 | `posicao_carteira` e `posicao_contrato` recebem o pagamento, por conexões novas |
| 06:52:30,1 | o checkpoint 66 termina, depois de 939,7 s, e o commit da transação é recusado: `producer is already fenced` |
| 07:00:40 | fim da espera de 25 min: `transicao_faixa` não recebeu nada |

| Job | Tabela | Demora | Limite |
|---|---|---|---|
| `posicao` | `posicao_contrato` | 1.012,0 s | 60 s |
| `carteira` | `posicao_carteira` | 1.011,0 s | 60 s |
| `espelho` | `transicao_faixa` | nunca chegou | 60 s |

## Por que a causa está confirmada

- As conexões presas são as que gravariam o pagamento. Elas aparecem como estabelecidas, mas nada do
  que enviam é confirmado, e as retransmissões vão de 0 a 15.
- O banco estava no ar: assim que o TCP desistiu, as conexões novas gravaram em menos de 1 s.
- O evento já estava calculado às 06:36:38. Dali até a gravação, 15 min 51 s, só a conexão o segurou.
- O watermark parado é efeito: só a subtarefa presa na gravação deixa de avançar.

Não foi identificado qual equipamento do caminho corta a conexão ociosa, nem depois de quanto tempo.

## Uma segunda espera, de 60 s, antes da gravação

Mesmo com a conexão boa, o pagamento não chegaria em 60 s. O `validador` e o `posicao` esperam 30 s sem
eventos novos antes de liberar o último, para manter a ordem (ADR 012, decisão 12). Com um evento só,
as duas esperas se somam: 30,4 s até `valido.core.*` e mais 30,2 s até o cálculo, 60,6 s no total. Com
tráfego contínuo isso não acontece, porque o evento seguinte libera o anterior.

## A transição perdida

O tópico `credito.contrato.faixa_atraso.v1` guarda o evento do contrato 7786 (partição 0, offset 187),
mas numa transação abortada:

| Leitura | Eventos no tópico | Do contrato 7786 |
|---|---|---|
| `read_uncommitted` | 509 | 1 |
| `read_committed` (a de todos os consumidores) | 508 | 0 |

A gravação presa segura o checkpoint por mais tempo que o prazo da transação (600 s), e o broker a
descarta. O estado do `posicao` já registra a faixa nova, então o evento não é emitido de novo. Um
alerta de faixa crítica sai pela mesma transação e se perderia do mesmo jeito.

O `espelho` não chegou a ser testado: não havia evento para ele gravar. As conexões dele com o banco
também estavam ociosas.

## O que a correção precisa garantir

1. Conexões que não ficam ociosas do ponto de vista da rede (keepalive curto).
2. Um limite para a espera de cada comando, muito abaixo dos 600 s da transação.
3. A espera por ociosidade dos dois jobs compatível com o limite de 60 s.
4. As três tabelas gravadas em até 60 s, e a transição presente no tópico com `read_committed`.

## Arquivos

- `pagamento-isolado-antes.json`: relatório, com conexões e watermarks a cada 30 s.
- `pagamento-isolado-antes-socket.txt`: mudanças de estado das conexões presas, sem endereços.

## Depois da correção (28/12/2026, UTC)

Mesmo ambiente no Azure, mesmo teste, com o código novo. Fonte parada desde 17:20:50 e última gravação no
`serving` pelo menos 21 min antes. O pagamento é do contrato 7896, de `mais_90` para `61_90`.

| Job | Tabela | Antes | Depois | Limite |
|---|---|---|---|---|
| `posicao` | `posicao_contrato` | 1.012,0 s | **21,5 s** | 60 s |
| `carteira` | `posicao_carteira` | 1.011,0 s | **21,0 s** | 60 s |
| `espelho` | `transicao_faixa` | nunca chegou | **37,1 s** | 60 s |

Nenhuma das 7 conexões com o banco retransmitiu, e nenhuma gravação falhou. As duas esperas de 10 s (ADR
014, decisão 10) explicam ~20 s; no `espelho` entra também a espera pelo checkpoint que fecha a transação.
Relatório: `pagamento-isolado-depois.json`.
