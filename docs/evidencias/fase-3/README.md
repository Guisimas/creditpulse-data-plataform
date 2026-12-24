# Evidências da fase 3: processamento em streaming

Validação final na rodada 9, em 24/12/2026, com o ambiente no Azure recriado do zero
(`make infra-up`, `make env`, `make migrate` e `make seed`) e a stack na VM de validação
(`make vm-validacao-up`: Standard_D4s_v4, 4 vCPU e 16 GB, brazilsouth, disco Premium P15; ADR 012,
decisão 9). As rodadas 1 a 8, que não fecharam, estão em `falhas-validacao-vm.md`.

| Critério | Evidência |
|---|---|
| Reconciliação (sessões 1 e 2) | `arquivo.md`, `reconciliacao-inicio-ao-vivo.json`, `reconciliacao-sessao1-fim.json`, `reconciliacao-sessao2.json` |
| Transições de faixa | `transicoes.md` |
| Rajadas e concentração | `alertas.md`, `alertas-sessao.json` |
| DLQ e taxa de DLQ | `dlq.md`, `dlq-injecao.json` |
| Arquivo e segunda sessão | `arquivo.md`, `arquivo-sessao1.json`, `arquivo-particoes.json` |
| Latência, atraso e memória | seção SLOs abaixo, `latencia-e2e.json`, `memoria.json`, `status-fim-ao-vivo.json`, `metricas-janela.json`, `metricas-postgres.json` |
| Segurança | seção Segurança abaixo, `rodada-9/seguranca/` |

## Linha do tempo (UTC, 24/12/2026)

| Passo | Início | Fim |
|---|---|---|
| `make infra-up` (a 1ª tentativa parou no firewall do cofre: `IP_LOCAL` antigo no `.env`) | 04:39 | 04:55 |
| `make env` e `make vm-validacao-up` | 04:55 | 05:01 |
| `make migrate` e `make seed` (na VM) | 05:01 | 05:04 |
| `test_streaming_velocity.py` (1ª, 20 de 21) | 05:05 | 05:21 |
| sessão de trabalho parada, com o ambiente ligado | ~05:22 | ~14:35 |
| `test_streaming_velocity.py` (2ª, 21 de 21; ADR 012, decisão 18) | 14:36 | 14:47 |
| testes, 1ª execução da suíte (609 passaram, 1 falhou, 1 erro) | 14:47 | 15:39 |
| módulos de streaming em sequência, depois das correções (9 de 9) | 16:03 | 16:35 |
| sessão 1: subida e reconciliação inicial | 16:36 | 16:49 |
| sessão 1: janela ao vivo de 2 h (injeção de falhas às 17:49) | 16:49 | 18:54 |
| sessão 2: fim da sessão 1, arquivo, `make down`, nova subida e reconciliação | 18:59 | 19:33 |
| segurança | 19:35 | 19:39 |
| testes, suíte completa: tentativa desfeita (pilha única) e final | 19:40 | 21:24 |

## SLOs da janela ao vivo

`make live MAX_MINUTOS=125` com o ritmo padrão (dia simulado de 60 s, 20 linhas/s) de 16:49:09 a
18:54:13. A medição cobre 2 h contínuas, de 16:49:09 a 18:49:13 (7.203,5 s).

### Latência ponta a ponta: aprovada com a meta revista para 15 s

`latencia-e2e.json` (commit no oltp → linha em `serving.posicao_contrato`, `"ok": false`):

| Amostras | Quantidade | p50 | p95 | p99 |
|---|---:|---:|---:|---:|
| mudanças de contrato | 110.890 | 6,0 s | 10,4 s | 15,7 s |
| fechamentos de dia (119 dias) | 3.287.363 | 8,7 s | 14,4 s | 16,5 s |
| **total** | **3.398.253** | **8,6 s** | **14,4 s** | **16,5 s** |

A meta era p95 abaixo de 10 s com pelo menos 1.000 amostras. O p95 caiu de 17,8 s (rodada 8) para
14,4 s com o INSERT de várias linhas (ADR 012, decisão 17), ainda acima dela, e o
`latencia-e2e.json` traz `ok: false` (`meta_p95_ms: 10000`), porque foi gerado com a meta antiga.
Em 24/12/2026 o responsável reviu a meta para **p95 < 15 s**, por ser um limite da arquitetura e
não do Postgres (ADR 012, decisão 20). Com a meta nova, 14.380 ms < 15.000 ms com 3.398.253
amostras: **aprovado**. O arquivo de evidência não foi alterado. Nenhuma amostra ficou sem par.

Onde está o tempo (`metricas-janela.json`, 476 amostras de 15 s):

- Escrita no serving: 3.394.879 linhas em 21.889 lotes, 12,2 ms por lote (12.763 linhas/s
  enquanto grava). O sink passou 3,7% do tempo gravando e não deu contrapressão em nenhum job.
- No Postgres, pelas sessões ativas: em 475 amostras, o `oltp` teve sessões em CPU 23 vezes e em
  E/S 6, e o `serving`, 14 e 7. O banco fica quase sempre sem fila.
- No Flink, o vértice "estado do contrato" da `posicao` teve ocupação p50 de 185 ms/s, p95 de
  270 ms/s e máximo de 970 ms/s: satura nas rajadas de fechamento, que regravam os ~28 mil
  contratos ativos a cada minuto. O JOIN final do `carteira` também chegou a 1.000 ms/s (p95 de
  438 ms/s). Às 17:25, a carga média da VM era de 4,7 (1 min), 3,8 (5 min) e 3,5 (15 min) para 4 vCPU.
- Esperas fixas de projeto em todo evento: o watermark de 2 s no `validador` e de novo na
  `posicao`, o lote de até 1 s e a captura. Elas explicam boa parte do p50 de 6,0 s das mudanças
  de contrato.

Métricas do Postgres no Azure Monitor (`make metricas-postgres`, `metricas-postgres.json`): ver a
seção "Postgres B1ms" abaixo.

### Atraso de consumo: aprovado

`pendentes` (o `pendingRecords` das fontes; ADR 012, decisão 14) no fim da janela
(`status-fim-ao-vivo.json`): 0 em seis jobs e 1 no `espelho`. Nos status de 17:25, 17:43, 17:49,
17:54 e 18:16, o maior foi 4 (`espelho`, logo depois da injeção). Meta: abaixo de 1.000. Os 7 jobs ficaram em RUNNING a janela
toda.

### Memória: aprovada

`memoria.json` (`make memoria`, 594 amostras de `docker stats` a cada 10 s): pico da soma de
4.436 MiB, para o teto de 8.192 MiB. Picos por contêiner: taskmanager 1.849 MiB (limite 2.688),
connect 856, jobmanager 762, redpanda 733, simulador 122, prometheus 120 e monitor do slot 57.

### Taxa de DLQ: aprovada

0 mensagem na DLQ sem injeção. Com a injeção e o reprocessamento, 11 em 1.324.654 eventos
(0,0008%). Detalhes em `dlq.md`.

## Postgres B1ms: é o gargalo?

Não. `make metricas-postgres JANELA=docs/evidencias/fase-3/latencia-e2e.json`, rodado na máquina do
operador antes do `make infra-down` (`metricas-postgres.json`, médias por minuto nos 120 min da
janela, servidor `psql-creditpulse-ae1bex`):

| Métrica | Média | p95 | Mínimo | Máximo |
|---|---:|---:|---:|---:|
| CPU (%) | 16,5 | 18,5 | 9,4 | 21,3 |
| créditos de CPU restantes | 106,9 | 108 | 105 | 109 |
| créditos de CPU consumidos | 0 | 0 | 0 | 0 |
| memória (%) | 66,6 | 67,5 | 63,2 | 67,8 |
| IOPS | 14,1 | 17 | 5 | 19 |
| fila de disco | 0 | 0 | 0 | 0 |
| conexões ativas | 24,4 | 25,5 | 20 | 26 |

O B1ms ficou com folga a janela toda: CPU abaixo de 22%, sem gastar créditos, sem fila de disco.
Isso confirma o que o lado do Flink mostrava: o sink grava em 12 ms por lote e passa 3,7% do tempo
gravando. Um Postgres maior não reduziria o p95. O tempo está no cálculo da `posicao` e do
`carteira`, que saturam a cada fechamento numa VM de 4 vCPU, e nas esperas fixas do watermark
(2 s no `validador` e 2 s na `posicao`) e do lote (até 1 s). A decisão sobre o próximo passo fica
com o responsável (ADR 012, decisão 17).

## Testes

- `uv run pytest flink/tests/test_streaming_velocity.py -s` na VM: 1ª execução, 20 de 21 rajadas
  (a perdida espalhada por 9 min 14 s; ADR 012, decisão 18); 2ª, depois da correção, 21 de 21
  (`rodada-9/logs-testes/velocity.log`).
- Suíte completa, 1ª execução: `ruff` ok, `pytest` com 609 passaram, 1 falhou
  (`test_toda_rajada_ao_vivo_gera_alerta`: 63 alertas de dias de outros módulos contados como
  falsos) e 1 erro no teardown (409, imagem do Connect em uso). `mvn -B verify`: 136 testes,
  `BUILD SUCCESS` (`rodada-9/logs-testes/`). As duas causas foram corrigidas (ADR 012, decisão 18).
  Uma primeira correção do 409, com uma pilha de captura só para `connect/tests` e `flink/tests`,
  fez 4 testes de `test_streaming.py` falharem (herdavam o estado dos testes do Connect) e foi
  desfeita antes do fim da suíte (`rodada-9/logs-testes-final-tentativa1/`).
- `test_streaming.py`, `test_streaming_dlq.py` e `test_streaming_velocity.py` em sequência, depois
  da correção: 9 passaram, 24 de 24 rajadas e 0 falsos (`rodada-9/logs-testes/velocity-suite.log`).
- Suíte completa final (`validar.sh testes` na VM, de 20:31 a 21:24): `ruff` ok; `pytest`
  com **611 passaram, 0 falharam e 0 erros** (49 min 15 s); `mvn -B verify` com **136 testes,
  0 falhas, `BUILD SUCCESS`** (`rodada-9/logs-testes-final/`).

## Segurança

- `make segredos`: nenhum achado, na máquina do operador e na VM
  (`rodada-9/seguranca/segredos-local.log` e `segredos-vm.log`). Na primeira execução na VM, o
  gitleaks acusou o `FLINK_SP_CLIENT_SECRET` dentro do `.env` (`segredos-vm-antes-da-correcao.log`),
  e na máquina do operador também a chave SSH da VM em `infra/.vm/`. Os dois são segredos locais
  que o `.gitignore` mantém fora do repositório. O `make segredos` passou a usar
  `.gitleaks-local.toml`, que estende a configuração do CI e libera só esses dois caminhos. Esse
  arquivo fica só na máquina do operador (`.git/info/exclude`) e o
  `bash infra/validacao_vm.sh copiar` o leva à VM; sem ele, o `make segredos` usa a configuração
  do CI. O CI continua com `.gitleaks.toml`, sem a liberação. Conferências: uma chave falsa plantada fora
  desses caminhos foi detectada, e a configuração do CI, rodada só sobre os arquivos versionáveis
  (`git ls-files -co --exclude-standard`), não achou nada.
- CPF em claro em `serving.alerta`
  (`SELECT count(*) FROM serving.alerta WHERE entidade_id ~ '\d{11}'`): 0 de 741 alertas
  (`rodada-9/seguranca/cpf-vm.log`). Os CPFs dos alertas de rajada saem mascarados
  (`***.118.279-**`).
- O log do `terraform apply` também passou pelo gitleaks sem achado. O primeiro aviso do
  `infra-up` ("possível segredo") era o Docker parado: o `docker run` saía com código 1, o mesmo
  de um achado. O `infra/operar.py` passou a pedir ao gitleaks um código próprio para achado.

## Duração e custo

### Duração

| Trecho (UTC, 24/12/2026) | Início | Fim | Duração |
|---|---|---|---|
| ambiente principal (`rg-creditpulse`), do `make infra-up` ao fim do `make infra-down` | 04:39 | 21:55 | 17 h 15 min |
| VM de validação, da criação ao `make vm-validacao-down` | 04:56 | 21:46 | 16 h 50 min |
| sessão de trabalho parada, com o ambiente e a VM ligados | ~05:22 | ~14:35 | ~9 h 13 min |
| trabalho efetivo (sem a parada) | | | ~8 h |

Remoção: `make vm-validacao-down` (VM, grupo `rg-creditpulse-validacao` e regras de firewall) às
21:46, e `make infra-down` às 21:55: 43 recursos removidos e 0 restantes em 7 min 26 s. Na
assinatura ficaram só o `rg-creditpulse-tfstate` (o estado do Terraform, preservado) e o
`NetworkWatcherRG`, que o Azure cria sozinho e não cobra. Nenhuma VM, disco ou IP público.

### Custo (`custo.json`)

Cost Management API (custo real, BRL), consultada às 21:41 UTC, antes da remoção:

| Resource group | 24/12/2026 | Dezembro até 24/12 |
|---|---:|---:|
| rg-creditpulse-validacao (VM, disco P15, rede) | 24,61 | 155,61 |
| rg-creditpulse (ADLS, Key Vault; Postgres na oferta gratuita) | 0,08 | 3,29 |
| rg-creditpulse-tfstate | 0,00 | 0,00 |
| rg-creditpulse-spike | — | 0,00 |
| **Total** | **24,68** | **158,91** |

- No dia da validação, a VM respondeu por 99,7% do custo: R$ 18,02 de VM, R$ 6,23 de disco e
  R$ 0,35 de rede. A VM ficou parada ~9 h 13 min das 16 h 50 min ligada (55%), o que
  responde por pouco mais da metade desse valor.
- O mês inclui as rodadas 1 a 8 (de 15 a 21/12), com a VM desalocada que cobrava o disco.
- O orçamento `orcamento-creditpulse` (valor 5,00 no Azure, gasto apurado de 3,22 no mês) foi
  removido com o ambiente. Com a VM, o custo do mês passa bem desse valor (ADR 012, decisão 9).
- A apuração do Azure tem até 24 h de atraso: o dia 24/12, inclusive as horas depois da consulta
  até a remoção, ainda pode crescer.
