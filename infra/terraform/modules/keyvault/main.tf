# Cofre de segredos: modo RBAC, rede restrita ao IP local, soft delete mínimo (7 dias) e sem
# purge protection, para que o `destroy` possa purgá-lo (research R3, R4; FR-005).

variable "nome" {
  type = string
}

variable "resource_group_name" {
  type = string
}

variable "regiao" {
  type = string
}

variable "tenant_id" {
  type = string
}

variable "operador_object_id" {
  type = string
}

variable "ip_local" {
  type = string
}

variable "segredos" {
  description = "Nome do segredo no cofre → valor."
  type        = map(string)
  sensitive   = true
}

variable "tags" {
  type = map(string)
}

resource "azurerm_key_vault" "this" {
  name                       = var.nome
  resource_group_name        = var.resource_group_name
  location                   = var.regiao
  tenant_id                  = var.tenant_id
  sku_name                   = "standard"
  rbac_authorization_enabled = true
  soft_delete_retention_days = 7
  purge_protection_enabled   = false
  tags                       = var.tags

  network_acls {
    default_action = "Deny"
    bypass         = "AzureServices"
    ip_rules       = ["${var.ip_local}/32"]
  }
}

resource "azurerm_role_assignment" "operador" {
  scope                = azurerm_key_vault.this.id
  role_definition_name = "Key Vault Secrets Officer"
  principal_id         = var.operador_object_id
}

# A atribuição de papel leva alguns segundos para valer no plano de dados do cofre.
resource "time_sleep" "propagacao_rbac" {
  depends_on      = [azurerm_role_assignment.operador]
  create_duration = "90s"
}

resource "azurerm_key_vault_secret" "this" {
  for_each     = nonsensitive(toset(keys(var.segredos)))
  name         = each.key
  value        = var.segredos[each.key]
  key_vault_id = azurerm_key_vault.this.id
  content_type = "senha gerada pelo Terraform"

  depends_on = [time_sleep.propagacao_rbac]
}

output "uri" {
  value = azurerm_key_vault.this.vault_uri
}

output "nome" {
  value = azurerm_key_vault.this.name
}

output "nomes_segredos" {
  value = sort(nonsensitive(keys(var.segredos)))
}

output "acesso_padrao_rede" {
  value = azurerm_key_vault.this.network_acls[0].default_action
}
