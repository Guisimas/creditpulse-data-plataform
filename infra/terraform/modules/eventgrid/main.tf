# Tópico do barramento de eventos para os alertas. Criado vazio, sem assinaturas e só com
# autenticação por Entra ID; a fase 4 dá ao `alert-relay` o papel de envio (research R7; FR-009).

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

resource "azurerm_eventgrid_topic" "this" {
  name                = var.nome
  resource_group_name = var.resource_group_name
  location            = var.regiao
  local_auth_enabled  = false
  tags                = var.tags
}

output "endpoint" {
  value = azurerm_eventgrid_topic.this.endpoint
}

output "autenticacao_local" {
  value = azurerm_eventgrid_topic.this.local_auth_enabled
}
