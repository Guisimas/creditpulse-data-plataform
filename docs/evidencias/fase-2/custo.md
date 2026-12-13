# Custo (SC-010)

Consulta à Cost Management API em 2026-12-13, depois da validação e da remoção do ambiente (custo
real do mês até a data, por resource group):

| Resource group | Custo (BRL) |
|---|---|
| rg-creditpulse | 0,0017 |
| rg-creditpulse-tfstate | 0,0005 |
| rg-creditpulse-spike | 0,0005 |
| **Total** | **0,0027** |

Bem abaixo do orçamento `orcamento-creditpulse` (US$ 5/mês). O Postgres B1MS segue na oferta
gratuita de 12 meses. O ambiente da fase (`rg-creditpulse`) foi removido ao fim da validação
(35 recursos, 0 restantes); fica só o `rg-creditpulse-tfstate`, com o state do Terraform.

A apuração do Azure tem até 24 h de atraso, então horas da sessão de 2026-12-13 ainda podem
aparecer no dia seguinte. O critério foi dado como concluído com o valor apurado nesta data, por
decisão do responsável.
