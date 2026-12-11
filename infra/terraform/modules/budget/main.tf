# Orçamento mensal no resource group do ambiente, com alerta por e-mail quando o gasto previsto
# passa do limite (research R8; FR-007).

variable "nome" {
  type = string
}

variable "resource_group_id" {
  type = string
}

variable "email_alerta" {
  type = string
}

variable "valor_usd" {
  type = number
}

resource "azurerm_consumption_budget_resource_group" "this" {
  name              = var.nome
  resource_group_id = var.resource_group_id
  amount            = var.valor_usd
  time_grain        = "Monthly"

  time_period {
    start_date = formatdate("YYYY-MM-01'T'00:00:00Z", timestamp())
  }

  notification {
    enabled        = true
    threshold      = 50
    operator       = "GreaterThan"
    threshold_type = "Actual"
    contact_emails = [var.email_alerta]
  }

  notification {
    enabled        = true
    threshold      = 100
    operator       = "GreaterThan"
    threshold_type = "Actual"
    contact_emails = [var.email_alerta]
  }

  notification {
    enabled        = true
    threshold      = 100
    operator       = "GreaterThan"
    threshold_type = "Forecasted"
    contact_emails = [var.email_alerta]
  }

  lifecycle {
    ignore_changes = [time_period]
  }
}

output "valor_usd" {
  value = azurerm_consumption_budget_resource_group.this.amount
}

output "alerta_previsto" {
  value = anytrue([
    for n in azurerm_consumption_budget_resource_group.this.notification :
    n.threshold_type == "Forecasted" && n.threshold == 100
  ])
}
