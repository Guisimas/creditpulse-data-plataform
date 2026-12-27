# Alertas no canal: entrega, duplicidade e logs da plataforma

Sessão ao vivo de 26/12/2026, das 01:17 às 02:17 UTC, na VM de validação (Standard_D4s_v4), com os
sete jobs do Flink, o `alert-relay` e a API no ar e a Function `enviar_alerta` publicada no Azure.

## O que a sessão exercitou

- 60 min de simulador ao vivo, com as rajadas da agenda e o período de concentração.
- Três reinícios do `alert-relay` (`docker compose restart`), cada um logo depois que um alerta de
  faixa de atraso entrou no buffer de um fechamento (01:27:31, 01:30:46 e 01:33:51 UTC).
- Dez reentregas forçadas de alertas já enviados (`python -m alert_relay.reenviar --alerta <id>
  --forcar-teste`, às 01:37 UTC), que a Function precisa ignorar.
- Antes da pilha, o teste de integração do caminho de alertas
  (`alert_relay/tests/test_integracao_alertas.py`): 2 de 2 aprovados em 50 s.

## Entrega (`make alertas-entrega`)

Arquivos: [`alertas-entrega.json`](alertas-entrega.json) (primeira medição, critério antigo,
`ok: false`) e [`alertas-entrega-20261226T023213.json`](alertas-entrega-20261226T023213.json)
(critério revisto, `ok: true`). Os dois leem os mesmos dados da sessão.

| Tipo | Qtd | Envio p50 | Envio p95 | Envio máx | Ponta a ponta p50 | Ponta a ponta p95 |
|---|---|---|---|---|---|---|
| `VELOCITY_CHECK` | 16 | 0,8 s | 4,4 s | 4,4 s | 23,8 s | 47,9 s |
| `CONCENTRACAO` | 1 | 1,0 s | 1,0 s | 1,0 s | 239,7 s | 239,7 s |
| `FAIXA_ATRASO` (resumos) | 68 | 6,5 s | 8,5 s | 12,6 s | 25,2 s | 419,3 s |

- **Envio** é do alerta gravado no `serving` até a mensagem no canal, com meta de 30 s: nenhum
  acima. **Ponta a ponta** é do commit de origem até o canal, registrada sem meta: 31 acima de
  30 s.
- A primeira medição usava a ponta a ponta como critério e reprovou. A quebra por alerta mostrou
  que o envio leva cerca de 1 s (7 a 8 s nos resumos, com a espera de 6 s) e que o resto está no
  processamento em streaming antes do alerta: 11 a 47 s nas rajadas, 239 s na concentração (o job
  emite no fechamento da janela) e até 420 s nos resumos dos 10 primeiros minutos, com o
  processamento ainda alcançando a carga histórica. O responsável revisou a meta para o envio
  (ADR 013, decisão 9).
- 338 alertas `enviado`, nenhum `pendente`, `enviando` ou `falhou` (nem `envio_incerto`, nem
  `nao_entregue`).
- Nenhum `mensagem_id` repetido entre alertas e resumos, com os três reinícios e as dez
  reentregas.
- 68 resumos (15 complementos) para 53 dias simulados; em todo dia, a soma das quantidades dos
  resumos é igual aos alertas `FAIXA_ATRASO` enviados.

## Logs da Function no Log Analytics

Consultas na tabela `FunctionAppLogs` pela API de consulta do Log Analytics, no intervalo de
2026-12-26T01:15:00Z a 2026-12-26T02:30:00Z.

**1. Sem filtro de busca: os logs da sessão chegaram.**

```kusto
FunctionAppLogs
| where TimeGenerated between (datetime(2026-12-26T01:15:00Z) .. datetime(2026-12-26T02:30:00Z))
| summarize linhas = count(), enviados = countif(Message has 'alerta_enviado'),
            duplicatas = countif(Message has 'duplicata_ignorada'),
            reservados = countif(Message has 'alerta_reservado'),
            falhas = countif(Message has 'alerta_falhou'),
            varreduras = countif(Message has 'varredura_concluida')
```

| linhas | enviados | duplicatas | reservados | falhas | varreduras |
|---|---|---|---|---|---|
| 2.076 | 85 | 17 | 85 | 0 | 65 |

Os 85 envios são os 68 resumos e os 17 alertas individuais. As 17 duplicatas ignoradas são as
10 reentregas forçadas e as releituras depois dos reinícios do relay.

**2. Com filtro: nenhum segredo, CPF ou dispositivo completo.**

```kusto
FunctionAppLogs
| where TimeGenerated between (datetime(2026-12-26T01:15:00Z) .. datetime(2026-12-26T02:30:00Z))
| extend webhook = Message has 'discord.com/api/webhooks' or Message has 'discordapp.com/api/webhooks',
         cpf = Message matches regex @'(^|[^0-9a-fA-F*-])\d{3}\.?\d{3}\.?\d{3}-?\d{2}([^0-9a-fA-F*]|$)',
         dispositivo = Message has_any (<os 8 dispositivo_id completos dos alertas da sessão>)
| summarize webhook = countif(webhook), cpf = countif(cpf), dispositivo = countif(dispositivo)
```

| webhook | cpf | dispositivo |
|---|---|---|
| 0 | 0 | 0 |

A lista de dispositivos foi lida de `serving.alerta` na hora da consulta e não é reproduzida aqui.
Uma primeira versão do padrão de CPF, sem excluir dígitos hexadecimais e hífen na borda, achou 3
linhas: eram trechos de 11 dígitos dentro de `alerta_id` (UUID) nos logs `alerta_reservado`, não
CPFs. Com a borda corrigida, zero. Um CPF formatado (`ddd.ddd.ddd-dd`) também dá zero.

## Prints do canal

[`discord-1.png`](discord-1.png): dois alertas de rajada, com o dispositivo abreviado e o CPF mascarado.
[`discord-2.png`](discord-2.png): resumo de entrada em mais de 90 dias de 29/03/2026 (28 contratos), da
sessão de 27/12/2026. Nenhum mostra a URL do webhook.

No primeiro, o Discord lê os asteriscos da máscara do CPF como negrito e não mostra todos. Os dígitos
ocultos não aparecem; é só apresentação.
