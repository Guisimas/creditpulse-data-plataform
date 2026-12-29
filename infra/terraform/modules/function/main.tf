# Aplicação de funções dos alertas: plano Flex Consumption (FC1), Python 3.12, identidade
# gerenciada e storage próprio sem chave compartilhada. O código (`functions/alertas/`) é
# publicado pelo `make funcao-publicar`, fora do Terraform.
#
# Os segredos chegam como app settings definidos aqui, não como referência ao cofre: o cofre só
# aceita o IP local, e a referência do App Service não passa por esse firewall.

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

variable "configuracao" {
  description = "App settings da função de envio (banco e webhook), inclusive segredos."
  type        = map(string)
  sensitive   = true
  default     = {}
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

locals {
  # O runtime acessa o storage pela identidade gerenciada, não por chave. O `AzureWebJobsStorage`
  # vazio é de propósito: sem ele, a aplicação recebe uma cadeia de conexão com chave, que tem
  # precedência sobre o `__accountName` e falha (o storage recusa chave), e o host não sobe.
  app_settings = merge(var.configuracao, {
    AzureWebJobsStorage              = ""
    AzureWebJobsStorage__accountName = azurerm_storage_account.this.name
  })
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
  instance_memory_in_mb  = 512

  app_settings = local.app_settings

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

output "storage_por_identidade" {
  description = "O runtime usa só a identidade gerenciada: cadeia de conexão vazia e o nome da conta."
  # Conferido no que o módulo define: a configuração vazia não volta na leitura do Azure, e procurá-la
  # no recurso quebrava o segundo `apply`.
  value = nonsensitive(
    local.app_settings["AzureWebJobsStorage"] == "" &&
    contains(keys(local.app_settings), "AzureWebJobsStorage__accountName")
  )
}

output "id" {
  value = azurerm_function_app_flex_consumption.this.id
}

output "memoria_mb" {
  value = azurerm_function_app_flex_consumption.this.instance_memory_in_mb
}

output "nomes_configuracao" {
  value = sort(nonsensitive(keys(var.configuracao)))
}

output "plano" {
  value = azurerm_service_plan.this.sku_name
}
