# Storage do state remoto do Terraform. Criado uma vez e mantido fora do `make infra-down`, para
# que o state sobreviva à remoção do ambiente.

locals {
  resource_group = "rg-creditpulse-tfstate"
  tags = {
    projeto = "creditpulse"
    fase    = "1"
    funcao  = "tfstate"
  }
}

data "azurerm_client_config" "atual" {}

resource "random_string" "sufixo" {
  length  = 6
  upper   = false
  special = false
}

resource "azurerm_resource_group" "tfstate" {
  name     = local.resource_group
  location = var.regiao
  tags     = local.tags
}

resource "azurerm_storage_account" "tfstate" {
  name                            = "stcptfstate${random_string.sufixo.result}"
  resource_group_name             = azurerm_resource_group.tfstate.name
  location                        = azurerm_resource_group.tfstate.location
  account_kind                    = "StorageV2"
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  shared_access_key_enabled       = false
  allow_nested_items_to_be_public = false
  min_tls_version                 = "TLS1_2"
  https_traffic_only_enabled      = true
  tags                            = local.tags

  # Versões e soft delete permitem recuperar um state corrompido ou apagado.
  blob_properties {
    versioning_enabled = true

    delete_retention_policy {
      days = 7
    }

    container_delete_retention_policy {
      days = 7
    }
  }
}

resource "azurerm_storage_container" "tfstate" {
  name                  = "tfstate"
  storage_account_id    = azurerm_storage_account.tfstate.id
  container_access_type = "private"
}

# Quem roda o Terraform lê e grava o state por Entra ID (`use_azuread_auth`).
resource "azurerm_role_assignment" "operador" {
  scope                = azurerm_storage_account.tfstate.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = data.azurerm_client_config.atual.object_id
}
