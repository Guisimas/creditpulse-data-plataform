# Identidade do Flink no data lake (fase 3): aplicativo e service principal
# `sp-creditpulse-flink`, com senha de 90 dias e o papel Storage Blob Data Contributor só no
# container `bronze`. O storage não aceita chave compartilhada; o sink Parquet usa OAuth de client
# credentials com essa identidade.

terraform {
  required_providers {
    azuread = {
      source = "hashicorp/azuread"
    }
    azurerm = {
      source = "hashicorp/azurerm"
    }
    time = {
      source = "hashicorp/time"
    }
  }
}

variable "nome" {
  type = string
}

variable "escopo_container" {
  description = "Id do Resource Manager do container bronze (único escopo do papel)."
  type        = string
}

variable "validade_dias" {
  type    = number
  default = 90
}

resource "azuread_application" "this" {
  display_name = var.nome
}

resource "azuread_service_principal" "this" {
  client_id = azuread_application.this.client_id
}

# A senha vence em `validade_dias`; um `apply` depois do vencimento gera uma nova.
resource "time_rotating" "senha" {
  rotation_days = var.validade_dias
}

resource "azuread_application_password" "this" {
  application_id = azuread_application.this.id
  display_name   = "flink-adls"
  end_date       = time_rotating.senha.rotation_rfc3339
  rotate_when_changed = {
    rotacao = time_rotating.senha.id
  }
}

resource "azurerm_role_assignment" "bronze" {
  scope                = var.escopo_container
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azuread_service_principal.this.object_id
}

output "client_id" {
  value = azuread_application.this.client_id
}

output "segredo" {
  value     = azuread_application_password.this.value
  sensitive = true
}

output "vencimento" {
  value = azuread_application_password.this.end_date
}

output "escopo_papel" {
  value = azurerm_role_assignment.bronze.scope
}

output "papel" {
  value = azurerm_role_assignment.bronze.role_definition_name
}
