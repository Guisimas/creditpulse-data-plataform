# US4 — Ao vivo no relógio acelerado, no Azure

- **Data**: 2026-12-11
- **Banco**: `oltp` em `psql-creditpulse-kfhab1`, depois da carga histórica (365 dias)
- **Configuração**: ritmo de originação 20 linhas/s, 60 s por dia simulado
- **Roteiro**: quickstart, passo 5
- **Consulta**: [consultas/06-ao-vivo.sql](consultas/06-ao-vivo.sql)

## 10 minutos ao vivo (SC-008, US4 cenários 1, 2, 3 e 5)

`make live MAX_MINUTOS=10`: saída 0, `ao_vivo_encerrado` com `motivo: max_minutos` e
`dias_fechados: 10`.

| Dia simulado | Linhas de originação | Ritmo medido (linhas/s) | Linhas de pagamento | Linhas de fechamento | Duração (s) |
|---|---|---|---|---|---|
| 2026-01-01 | 1.210 | 20,14 | 2.392 | 156 | 60,09 |
| 2026-01-02 | 1.218 | 20,28 | 2.349 | 154 | 60,07 |
| 2026-01-03 | 1.213 | 20,19 | 2.427 | 146 | 60,07 |
| 2026-01-04 | 1.204 | 20,04 | 2.442 | 129 | 60,07 |
| 2026-01-05 | 1.210 | 20,14 | 2.503 | 149 | 60,07 |
| 2026-01-06 | 1.215 | 20,22 | 2.537 | 150 | 60,09 |
| 2026-01-07 | 1.210 | 20,14 | 2.441 | 130 | 60,07 |
| 2026-01-08 | 1.228 | 20,43 | 2.526 | 151 | 60,12 |
| 2026-01-09 | 1.206 | 20,07 | 2.448 | 122 | 60,08 |
| 2026-01-10 | 1.231 | 20,49 | 2.418 | 150 | 60,07 |

Todos os dias ficaram dentro de ±20% do configurado (16 a 24 linhas/s); pagamentos e fechamento
foram contados à parte.

Depois da execução: 375 dias no calendário (365 + 10), último dia 2026-01-10, 0 lacunas, 0
parcelas abertas com vencimento até o último dia fechado (todas viraram `vencida` ou foram
pagas), 0 `idempotency_key` repetidas e 0 parcelas com mais de um pagamento.

**Observação**: o computador entrou em suspensão das 19:26 às 19:59 UTC durante o 1º dia. O
relógio monotônico do contêiner não conta o tempo suspenso, então o ritmo e a duração de cada dia
seguem válidos; o processo levou mais tempo de relógio de parede, mas fechou exatamente 10 dias.

## Queda de conexão (FR-026, caso de borda "Conexão perdida")

Ocorrida de verdade na suspensão acima: na operação 44 do dia 2026-01-01, a conexão TLS com o
Azure caiu (`conexao_perdida`, "SSL error: unexpected eof while reading"). O simulador reconectou
na 1ª tentativa, depois de 1 s (`conexao_retomada`, mesma `data_referencia` e `operacao`), e
seguiu sem perda nem duplicidade (0 pagamentos duplicados na consulta acima). O mesmo caso é
coberto por queda forçada (`pg_terminate_backend`) em `simulator/tests/test_retomada_ao_vivo.py`.

## Religamento no meio do dia (US4 cenário 4)

| Passo | Resultado |
|---|---|
| `make live MAX_MINUTOS=3`, SIGINT cerca de 30 s depois de fechar o 1º dia | Fechou 2026-01-11; parou com `motivo: sinal`; `simulador.progresso` = (2026-01-12, 72 operações) |
| `make live MAX_MINUTOS=2` | `dia_retomado` em 2026-01-12 na `operacao` 72; fechou 2026-01-12 e 2026-01-13; `motivo: max_minutos` |
| Conferência | 378 dias, último 2026-01-13, 0 lacunas, 0 abertas já vencidas, 0 pagamentos duplicados |

O dia retomado registra só as operações aplicadas depois do religamento (424 linhas de
originação), por isso o seu `ritmo_medido` é menor; o dia seguinte voltou a 20,48 linhas/s.
