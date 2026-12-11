# Aplicação de funções dos alertas: plano Flex Consumption (FC1), Python 3.12, identidade
# gerenciada e storage próprio sem chave compartilhada. Nenhum código é publicado nesta fase
# (research R7; FR-009).

variable "nome" {
  type = string
}

variable "nome_storage" {
  type = string
}

variable "resource_group_name" {
  type = string
}

variable "regiao" {
  type = string
}

variable "workspace_id" {
  type = string
}

variable "tags" {
  type = map(string)
}

resource "azurerm_storage_account" "this" {
  name                            = var.nome_storage
  resource_group_name             = var.resource_group_name
  location                        = var.regiao
  account_kind                    = "StorageV2"
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  shared_access_key_enabled       = false
  allow_nested_items_to_be_public = false
  min_tls_version                 = "TLS1_2"
  https_traffic_only_enabled      = true
  tags                            = var.tags
}

resource "azurerm_storage_container" "deploy" {
  name                  = "deploy"
  storage_account_id    = azurerm_storage_account.this.id
  container_access_type = "private"
}

resource "azurerm_service_plan" "this" {
  name                = "asp-${var.nome}"
  resource_group_name = var.resource_group_name
  location            = var.regiao
  os_type             = "Linux"
  sku_name            = "FC1"
  tags                = var.tags
}

resource "azurerm_function_app_flex_consumption" "this" {
  name                = var.nome
  resource_group_name = var.resource_group_name
  location            = var.regiao
  service_plan_id     = azurerm_service_plan.this.id

  storage_container_type      = "blobContainer"
  storage_container_endpoint  = "${azurerm_storage_account.this.primary_blob_endpoint}${azurerm_storage_container.deploy.name}"
  storage_authentication_type = "SystemAssignedIdentity"

  runtime_name           = "python"
  runtime_version        = "3.12"
  maximum_instance_count = 40
  instance_memory_in_mb  = 2048

  # O runtime acessa o storage pela identidade gerenciada, não por chave.
  app_settings = {
    AzureWebJobsStorage__accountName = azurerm_storage_account.this.name
  }

  identity {
    type = "SystemAssigned"
  }

  site_config {}

  tags = var.tags
}

resource "azurerm_role_assignment" "storage_funcao" {
  for_each = toset([
    "Storage Blob Data Owner",
    "Storage Queue Data Contributor",
    "Storage Table Data Contributor",
  ])
  scope                = azurerm_storage_account.this.id
  role_definition_name = each.key
  principal_id         = azurerm_function_app_flex_consumption.this.identity[0].principal_id
}

resource "azurerm_monitor_diagnostic_setting" "logs" {
  name                       = "logs-para-log-analytics"
  target_resource_id         = azurerm_function_app_flex_consumption.this.id
  log_analytics_workspace_id = var.workspace_id

  enabled_log {
    category = "FunctionAppLogs"
  }
}

output "nome" {
  value = azurerm_function_app_flex_consumption.this.name
}

output "plano" {
  value = azurerm_service_plan.this.sku_name
}
