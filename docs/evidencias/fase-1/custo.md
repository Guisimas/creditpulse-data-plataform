# Custo da fase 1

- **Consulta**: API do Cost Management (`Microsoft.CostManagement/query`, `ActualCost`,
  `MonthToDate`, por dia, resource group e categoria), em 2026-12-11 às 20:40 UTC
- **Moeda da conta**: BRL
- **Limite do alerta**: US$ 5 por mês, no orçamento `orcamento-creditpulse` (escopo
  `rg-creditpulse`)

## Uso do ambiente

O ambiente da fase 1 ficou ligado por cerca de 1 h 40 min em 2026-12-11 (criação às 19:04 UTC,
remoção concluída às 20:43 UTC), com a carga histórica três vezes e 15 minutos de ao vivo. A
validação de 48 h ligado foi trocada, por decisão do responsável, pela remoção imediata e a
conferência do custo já registrado.

## Custo registrado até a consulta

| Data | Resource group | Categoria | Custo (BRL) |
|---|---|---|---|
| 2026-12-10 | `rg-creditpulse-spike` (fase 0) | Azure Database for PostgreSQL | 0,00 |
| 2026-12-10 | `rg-creditpulse-spike` (fase 0) | Bandwidth | 0,00 |
| 2026-12-10 | `rg-creditpulse-spike` (fase 0) | Storage | 0,0005 |
| 2026-12-11 | `rg-creditpulse-spike` (fase 0) | Azure Database for PostgreSQL | 0,00 |
| **Total do mês** | | | **R$ 0,0005** |

O Postgres B1MS aparece com custo zero (oferta gratuita da conta, confirmada no ADR 009, P3).
O uso de `rg-creditpulse` e `rg-creditpulse-tfstate` ainda não aparece: o Cost Management
registra o consumo com atraso de 8 a 24 horas.

## Decisão

O valor registrado no dia da validação (R$ 0,0005, bem abaixo de US$ 5) foi aceito como
evidência do critério de custo. Para acompanhar, vale repetir a consulta em 2026-12-12 ou 2026-12-13, para
ver o dia 2026-12-11 de `rg-creditpulse` e `rg-creditpulse-tfstate` completo e confirmar que o
mês fica abaixo do limite do alerta.
Esperado: perto de zero, porque o Postgres e o armazenamento de até 32 GiB estão na oferta
gratuita, e os demais serviços (Event Grid, Flex Consumption sem execuções, Log Analytics com
cota diária de 0,15 GB, Key Vault com poucas operações) ficam nas cotas gratuitas.
