# Identidade de leitura do Databricks: aplicativo Entra, service principal e segredo com
# validade até o fim da fase, só com leitura no container de teste (FR-016, research R5).

variable "nome" {
  type = string
}

variable "escopo_leitura" {
  description = "ID do container que a identidade pode ler."
  type        = string
}

variable "fim_da_fase" {
  type = string
}

data "azuread_client_config" "atual" {}

resource "azuread_application" "this" {
  display_name = var.nome
  owners       = [data.azuread_client_config.atual.object_id]
}

resource "azuread_service_principal" "this" {
  client_id = azuread_application.this.client_id
  owners    = [data.azuread_client_config.atual.object_id]
}

resource "azuread_application_password" "this" {
  application_id = azuread_application.this.id
  display_name   = "fase-0"
  end_date       = var.fim_da_fase
}

resource "azurerm_role_assignment" "leitura" {
  scope                = var.escopo_leitura
  role_definition_name = "Storage Blob Data Reader"
  principal_id         = azuread_service_principal.this.object_id
}

output "client_id" {
  value = azuread_application.this.client_id
}

output "tenant_id" {
  value = data.azuread_client_config.atual.tenant_id
}

output "client_secret" {
  value     = azuread_application_password.this.value
  sensitive = true
}
