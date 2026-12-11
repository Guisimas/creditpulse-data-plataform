# Log Analytics: logs do Postgres e da Function App. A cota diária fica abaixo dos 5 GB/mês
# gratuitos (research R7).

variable "nome" {
  type = string
}

variable "resource_group_name" {
  type = string
}

variable "regiao" {
  type = string
}

variable "tags" {
  type = map(string)
}

resource "azurerm_log_analytics_workspace" "this" {
  name                = var.nome
  resource_group_name = var.resource_group_name
  location            = var.regiao
  sku                 = "PerGB2018"
  retention_in_days   = 30
  daily_quota_gb      = 0.15
  tags                = var.tags
}

output "id" {
  value = azurerm_log_analytics_workspace.this.id
}

output "cota_diaria_gb" {
  value = azurerm_log_analytics_workspace.this.daily_quota_gb
}
