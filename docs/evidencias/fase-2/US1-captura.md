# US1 — Toda mudança do core vira evento

Ambiente: Postgres B1MS no Azure (recriado em 2026-12-13, histórico de 12 meses da fase 1), stack
local com Redpanda v25.1.9 e Debezium 3.1.3. Sessão nova: tópicos vazios, retrato inicial completo.

## Retrato inicial (SC-001)

`make cdc-up ESPERAR=1` com o simulador parado: conector `RUNNING` e retrato concluído em
**36,8 s**. Em seguida, `make reconciliar RETRATO=1` → [`retrato.json`](retrato.json):

| Tabela | Linhas no banco | Mensagens `op=r` | Repetidas |
|---|---|---|---|
| cliente | 20.456 | 20.456 | 0 |
| proposta | 45.555 | 45.555 | 0 |
| contrato | 29.843 | 29.843 | 0 |
| parcela | 582.840 | 582.840 | 0 |
| pagamento | 145.943 | 145.943 | 0 |
| calendario_operacional | 365 | 365 | 0 |

Os 12 tópicos de `connect/topicos.toml` foram criados pelo `cdc-up`, com a criação automática do
broker desligada; partições e retenção conferidas pelo teste de integração
`test_topicos_com_particoes_e_retencao`.

## Latência commit → tópico (SC-002)

`make latencia DURACAO_MIN=30` com `make live` no ritmo padrão (20 linhas/s de originação) →
[`latencia.json`](latencia.json). Sonda com um relógio só (research C5), que superestima a
latência real por incluir a ida ao banco:

| Amostras | Perdidas | p50 | p95 | p99 | Máx. |
|---|---|---|---|---|---|
| 900 | 0 | 125 ms | **188 ms** | 219 ms | 1.047 ms |

## Carga real e servidor (SC-008, FR-015)

Na mesma janela, o ritmo de originação medido pelo simulador ficou entre 19,92 e 20,51 linhas/s
(configurado: 20), 0 de 30 dias fora de ±20% → [`ritmo-simulador.json`](ritmo-simulador.json).
CPU máxima do servidor de 22% → [`servidor-azure.md`](servidor-azure.md).

## `before` completo (SC-003)

`python -m connect.evidencia_before` depois da janela ao vivo →
[`before-completo.json`](before-completo.json):

| Tabela | Alterações | Com `before` completo | Divergentes na amostra de 200 |
|---|---|---|---|
| contrato | 29.450 | 29.450 (100%) | 0 |
| parcela | 33.154 | 33.154 (100%) | 0 |

## Estado depois de 35 min ao vivo

`make reconciliar` com o simulador parado → [`estado-apos-ao-vivo.json`](estado-apos-ao-vivo.json):
contagem e soma exata dos valores monetários iguais nas 6 tabelas, 0 repetidos.
