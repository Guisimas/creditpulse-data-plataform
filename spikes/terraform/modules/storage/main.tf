# ADLS Gen2 da fase: sem chave de acesso, sem acesso anônimo, só HTTPS e TLS 1.2 (FR-019).

variable "nome" {
  type = string
}

variable "resource_group_name" {
  type = string
}

variable "regiao" {
  type = string
}

data "azurerm_client_config" "atual" {}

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
}

resource "azurerm_storage_container" "spike" {
  name                  = "spike"
  storage_account_id    = azurerm_storage_account.this.id
  container_access_type = "private"
}

# Quem roda o Terraform envia o Parquet e gera o SAS de delegação pelo `az login`.
resource "azurerm_role_assignment" "operador" {
  scope                = azurerm_storage_account.this.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = data.azurerm_client_config.atual.object_id
}

output "conta" {
  value = azurerm_storage_account.this.name
}

output "container" {
  value = azurerm_storage_container.spike.name
}

output "container_id" {
  value = "${azurerm_storage_account.this.id}/blobServices/default/containers/${azurerm_storage_container.spike.name}"
}
