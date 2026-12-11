# Orçamento de US$ 5 no resource group da fase, com alerta por e-mail (FR-012, SC-008).

variable "resource_group_id" {
  type = string
}

variable "email_alerta" {
  type = string
}

resource "azurerm_consumption_budget_resource_group" "this" {
  name              = "orcamento-creditpulse-spike"
  resource_group_id = var.resource_group_id
  amount            = 5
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
    threshold_type = "Forecasted"
    contact_emails = [var.email_alerta]
  }

  lifecycle {
    ignore_changes = [time_period]
  }
}
