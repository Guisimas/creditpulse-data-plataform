# Evidências da fase 1 — Fundação

Cada critério de aceite e cada critério de sucesso da fase 1 aponta para a
sua evidência. **Local** = coberto por teste automático (`make test`, sem nuvem). **Nuvem** =
registrado num arquivo desta pasta depois da validação no Azure, seguindo o roteiro da fase.

| Situação | Significado |
|---|---|
| ✅ | evidência registrada |
| ⏳ | pendente |
| — | retirado do escopo |

## Critérios de aceite da fase 1

| Critério | Evidência | Situação |
|---|---|---|
| `terraform apply` do zero cria Postgres, ADLS, Key Vault, Event Grid, Function App, Log Analytics e alerta de orçamento; `destroy` remove tudo | Local: `infra/terraform/tests/fundacao.tftest.hcl`. Nuvem: [ambiente.md](ambiente.md) | ✅ |
| State remoto num container do Storage | Local: `infra/bootstrap/tests/bootstrap.tftest.hcl`. Nuvem: [ambiente.md](ambiente.md) | ✅ |
| Migrações criam as sete tabelas com todas as constraints; um teste confirma a recusa de cada uma | Local: `db/tests/test_constraints.py` (recusa e aceite por constraint e por coluna obrigatória, com meta-teste de cobertura). Nuvem: [migracoes.md](migracoes.md) | ✅ |
| O simulador carrega 12 meses (cerca de 20 mil clientes, 30 mil contratos) e segue ao vivo | Local: `simulator/tests/test_padroes.py`, `test_ao_vivo.py`. Nuvem: [historico.md](historico.md), [ao-vivo.md](ao-vivo.md) | ✅ |
| A mesma semente gera os mesmos dados | Local: `simulator/tests/test_determinismo.py`. Nuvem: [historico.md](historico.md) | ✅ |
| Inadimplência cartão > pessoal > consignado e safra piorada visível numa consulta | Local: `simulator/tests/test_padroes.py`. Nuvem: [historico.md](historico.md) e `consultas/` | ✅ |

## Critérios de sucesso

| # | O que mede | Evidência | Situação |
|---|---|---|---|
| 1 | Criação e remoção em até 30 min cada, com 0 recursos restantes | [ambiente.md](ambiente.md): criação em cerca de 15 min, remoção em 7 min 31 s, 0 recursos restantes | ✅ |
| 2 | Segunda criação seguida reporta 0 alterações | [ambiente.md](ambiente.md) | ✅ |
| 3 | 0 segredos no repositório e nos logs | `make segredos`, [ambiente.md](ambiente.md) e o 1º CI no GitHub (run 48872410742: jobs `python`, `segredos` e `terraform` nas 3 raízes verdes; o push protection do GitHub também não bloqueou nada) | ✅ |
| 4 | 100% das regras com teste de recusa e aceite | `db/tests/test_constraints.py`: 191 testes passando em 2026-12-11, com o meta-teste que compara o catálogo de casos ao `pg_constraint` | ✅ |
| 5 | Carga histórica em até 60 minutos | [historico.md](historico.md) | ✅ |
| 6 | Duas cargas com a mesma semente idênticas | `simulator/tests/test_determinismo.py` e [historico.md](historico.md) | ✅ |
| 7 | Ordem por modalidade e safra piorada | `simulator/tests/test_padroes.py` e [historico.md](historico.md) | ✅ |
| 8 | 10 dias em 10 minutos e ritmo a ±20% | `simulator/tests/test_ao_vivo.py` e [ao-vivo.md](ao-vivo.md) | ✅ |
| 9 | Custo abaixo do alerta de US$ 5 | [custo.md](custo.md): R$ 0,0005 no mês em 2026-12-11 (valor do dia aceito como evidência) | ✅ |
| 10 | Outra pessoa sobe a fase só com o README | Retirado do escopo da fase 1 em 2026-12-11, por decisão do responsável (sem verificação) | — |

## Medições locais (sem nuvem, referência)

Carga completa com a configuração padrão (semente 20261211) num Postgres 16 em contêiner local,
em 2026-12-11:

| Medida | Valor | Faixa aceita |
|---|---|---|
| Clientes | 20.456 | 18.000 a 22.000 |
| Contratos | 29.843 | 27.000 a 33.000 |
| Parcelas | 582.840 | 540.000 a 660.000 |
| Dias no calendário | 365 | 365 |
| Over90 por modalidade | cartão 6,9% > pessoal 4,3% > consignado 1,1% | cartão > pessoal > consignado |
| Over30 no MOB 6, safra 2025-04 | 11,9% (a maior; a seguinte, 2025-03, tem 9,9%) | a maior entre as safras |
| Duração | 183 s | até 60 min (medido na nuvem) |

A validação que conta para os critérios é a da nuvem, registrada nos arquivos acima.
