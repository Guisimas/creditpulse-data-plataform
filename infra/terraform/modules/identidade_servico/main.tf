# Identidade de um serviço que roda fora do Azure: aplicativo e service principal, senha com
# validade e um único papel num escopo dado. Usado pelo Flink (data lake, fase 3), pelo relay
# dos alertas (Event Grid, fase 4) e pelo caminho analítico (leitura do data lake e firewall do
# Postgres, fase 6). Menor privilégio: o escopo é o recurso, nunca o grupo.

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

variable "escopo" {
  description = "Id do Resource Manager do único recurso em que o papel vale."
  type        = string
}

variable "papel" {
  description = "Nome do papel atribuído no escopo."
  type        = string
}

variable "papel_id" {
  description = "Id do papel, quando ele é personalizado e criado no mesmo plano (o nome fica só como rótulo)."
  type        = string
  default     = null
}

variable "descricao_senha" {
  description = "Nome exibido da senha no aplicativo."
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
  display_name   = var.descricao_senha
  end_date       = time_rotating.senha.rotation_rfc3339
  rotate_when_changed = {
    rotacao = time_rotating.senha.id
  }
}

resource "azurerm_role_assignment" "this" {
  scope                = var.escopo
  role_definition_name = var.papel_id == null ? var.papel : null
  role_definition_id   = var.papel_id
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
  value = azurerm_role_assignment.this.scope
}

output "papel" {
  value = var.papel_id == null ? azurerm_role_assignment.this.role_definition_name : var.papel
}
