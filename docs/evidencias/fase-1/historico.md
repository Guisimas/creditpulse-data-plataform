# US3 — Carga histórica no Azure

- **Data**: 2026-12-11
- **Banco**: `oltp` em `psql-creditpulse-kfhab1` (B1MS, brazilsouth), carga feita da máquina
  local pelo contêiner do simulador (`make seed`)
- **Configuração**: `simulator/config/padrao.toml`, semente 20261211, hash
  `22cf72d349b98b014ee7f1081e0a133adc45b70023da07b433fe11b48b3ebc23`
- **Roteiro**: quickstart, passo 4
- **Consultas**: [consultas/](consultas/), rodadas com `consultas/rodar.py`

## Tempo (SC-005)

| Carga | `duracao_s` (evento `carga_concluida`) | `make seed` completo |
|---|---|---|
| 1ª, banco vazio | 168,6 s | 3 min 19 s (inclui o build da imagem) |

Limite: 60 minutos.

## Volumes (US3 cenário 1; caso de borda "Disco do banco")

Consulta: [consultas/02-volumes.sql](consultas/02-volumes.sql)

| Item | Obtido | Aceito |
|---|---|---|
| Clientes | 20.456 | 18.000 a 22.000 |
| Propostas | 45.555 | — |
| Contratos | 29.843 | 27.000 a 33.000 |
| Parcelas | 582.840 | 540.000 a 660.000 |
| Pagamentos | 145.943 | — |
| Dias no calendário | 365 (2025-01-01 a 2025-12-31) | 365 |
| Soma do saldo devedor | 208.306.055,69 | — |
| Tamanho do banco | 132 MB | bem abaixo de 32 GiB |

## Padrões (SC-007, US3 cenários 3 a 5)

Over90 por modalidade ([consultas/03-over90-por-modalidade.sql](consultas/03-over90-por-modalidade.sql)):

| Modalidade | Taxa over90 em 2025-12-31 |
|---|---|
| cartao | 6,95% |
| pessoal | 4,29% |
| consignado | 1,07% |

Over30 no MOB 6 por safra ([consultas/04-safra-mob6.sql](consultas/04-safra-mob6.sql)):

| Safra | Contratos | Over30 no MOB 6 |
|---|---|---|
| **2025-04** (piorada) | 2.458 | **11,92%** |
| 2025-03 | 2.523 | 9,91% |
| 2025-06 | 2.499 | 8,60% |
| 2025-05 | 2.552 | 8,31% |
| 2025-02 | 2.229 | 8,03% |
| 2025-01 | 2.499 | 7,20% |

Rajadas e concentração ([consultas/05-rajadas-e-concentracao.sql](consultas/05-rajadas-e-concentracao.sql)):

| Item | Valor |
|---|---|
| Maior número de propostas do mesmo cliente em 10 min | 8 |
| Maior número de propostas do mesmo dispositivo em 10 min | 8 |
| Propostas de pessoal na BA por dia, de 2025-09-01 a 2025-09-21 | 10,62 |
| Propostas de pessoal na BA por dia, no resto de 2025 | 3,60 |

## Determinismo, interrupção e recusa (SC-006, US3 cenário 6, FR-027)

| Passo | Resultado |
|---|---|
| `SIM_SEMENTE=1 make seed` sobre a carga completa | Saída 2: "o banco tem uma carga de outra semente ou configuração (semente 20261211); rode `make seed LIMPAR=1` …"; nenhum dado alterado |
| `make seed LIMPAR=1`, interrompido com SIGINT depois de 110 dias | Evento `banco_limpo`, 110 `dia_carregado`, evento `interrompido`, saída 0 |
| `make seed` (retomada) | `carga_iniciada` com `retomando_de: 2025-04-21`; `carga_concluida` em 119,9 s |
| Resultado final da retomada | Contagens por tabela e soma do saldo devedor **idênticas** às da 1ª carga (diferença 0) |

A carga local de referência (Postgres 16 em contêiner, mesma semente) também deu exatamente as
mesmas contagens e a mesma soma: [README.md](README.md), "Medições locais".
