# Alertas de rajada e de concentração ao vivo

Rodada 9, sessão 1, em 24/12/2026, na VM de validação, com o ambiente novo (`make infra-up` e
`make seed` no mesmo dia; o período de concentração ao vivo cai dentro da sessão). Janela ao vivo
de 16:49:09 a 18:54:13 UTC (`make live MAX_MINUTOS=125`): 125 dias simulados, de 01/01 a
05/05/2026, ou 3.000 horas simuladas. Conferência: `make alertas-conferir`
(`alertas-sessao.json`, `"ok": true`).

## Rajadas

| Medida | Valor |
|---|---:|
| rajadas injetadas na sessão | 33 (17 por CPF, 16 por dispositivo) |
| rajadas com alerta para a entidade certa | 33 |
| rajadas sem alerta | 0 |
| alertas de rajada fora da agenda (falsos) | 0 |
| falsos por hora simulada | 0,0 |
| alertas com `alerta_id` divergente do esperado | 0 |
| alertas vindos do retrato | 0 |

Alertas VELOCITY_CHECK no `serving.alerta`: 33, sendo 25 ATENCAO e 8 CRITICO (8 propostas ou
mais na janela). Há um alerta por rajada, mesmo vista por várias janelas sobrepostas.

Esta rodada usa as rajadas do simulador em 9 min (ADR 012, decisão 18). Antes dela,
`test_streaming_velocity.py` detectou 20 de 21 rajadas, e a perdida estava espalhada por
9 min 14 s. Com a mudança, o mesmo teste deu 21 de 21 na VM, e esta sessão, 33 de 33.

## Concentração

Período injetado (`[concentracao_ao_vivo]`): BA/pessoal, de 30/01 a 13/02/2026 (dias 30 a 44
depois do histórico), dentro da sessão.

| Segmento | Alertas | Severidade | Janela | Razão (limite 2,0) | Contratos recentes |
|---|---:|---|---|---:|---:|
| BA/pessoal | 1 | CRITICO | 29/01 a 18/02/2026 | 4,91 | 49 |
| outros segmentos | 0 | — | — | — | — |

Descrição gravada: "originação recente de pessoal em BA 4.91 vezes a habitual" (participação
recente de 16,4% contra 3,2% habitual, `versao_regra` `concentracao-v1`).

## Amostra de `serving.alerta`, com o CPF mascarado

| Tipo | Entidade | Severidade | Janela | Descrição |
|---|---|---|---|---|
| VELOCITY_CHECK | cpf `***.118.279-**` | CRITICO | 05/01/2026 14:42 a 15:01 | 8 propostas do mesmo CPF em 10 min |
| VELOCITY_CHECK | cpf `***.238.279-**` | ATENCAO | 13/01/2026 11:59 a 12:10 | 5 propostas do mesmo CPF em 10 min |
| VELOCITY_CHECK | cpf `***.963.658-**` | ATENCAO | 17/01/2026 13:00 a 13:18 | 7 propostas do mesmo CPF em 10 min |
| VELOCITY_CHECK | dispositivo `9fad20ad…` | CRITICO | 07/01/2026 20:02 | 8 propostas do mesmo dispositivo em 10 min |
| CONCENTRACAO | segmento `BA/pessoal` | CRITICO | 29/01 a 18/02/2026 | originação recente de pessoal em BA 4.91 vezes a habitual |

Os CPFs são do simulador (dados sintéticos). No fim da validação, `serving.alerta` tinha 741
alertas (1 de concentração, 707 de faixa de atraso e 33 de rajada) e 0 com 11 dígitos seguidos
no `entidade_id` (ver `README.md`, seção Segurança).

## Resultado

Rajadas aprovadas: 33 de 33 rajadas com alerta e 0 falso por hora simulada (meta abaixo de 1), sem
alerta do retrato. Concentração aprovada: um único alerta de concentração, para BA/pessoal, no período
injetado, e nenhum para outro segmento.
