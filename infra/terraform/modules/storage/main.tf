# Data lake (ADLS Gen2): sem chave de acesso, sem acesso anônimo, só HTTPS e TLS 1.2. Os
# containers ficam vazios até a fase 3.

variable "nome" {
  type = string
}

variable "resource_group_name" {
  type = string
}

variable "regiao" {
  type = string
}

variable "operador_object_id" {
  type = string
}

variable "tags" {
  type = map(string)
}

resource "azurerm_storage_account" "this" {
  name                            = var.nome
  resource_group_name             = var.resource_group_name
  location                        = var.regiao
  account_kind                    = "StorageV2"
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  is_hns_enabled                  = true
  shared_access_key_enabled       = false
  allow_nested_items_to_be_public = false
  min_tls_version                 = "TLS1_2"
  https_traffic_only_enabled      = true
  tags                            = var.tags
}

resource "azurerm_storage_container" "this" {
  for_each              = toset(["bronze", "checkpoints"])
  name                  = each.key
  storage_account_id    = azurerm_storage_account.this.id
  container_access_type = "private"
}

resource "azurerm_role_assignment" "operador" {
  scope                = azurerm_storage_account.this.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = var.operador_object_id
}

output "conta" {
  value = azurerm_storage_account.this.name
}

output "containers" {
  value = sort(keys(azurerm_storage_container.this))
}

output "bronze_id" {
  description = "Id do Resource Manager do container bronze (escopo do papel do Flink, fase 3)."
  value       = azurerm_storage_container.this["bronze"].id
}

output "chave_compartilhada" {
  value = azurerm_storage_account.this.shared_access_key_enabled
}
