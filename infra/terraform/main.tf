# Ambiente de nuvem da fase 1: servidor Postgres com os bancos `oltp` e `serving`, data
# lake, cofre de segredos, tópico do Event Grid, Function App, Log Analytics e orçamento.

locals {
  tags = {
    projeto = "creditpulse"
    fase    = "1"
  }
  s             = random_string.sufixo.result
  regiao_funcao = var.regiao_funcao != "" ? var.regiao_funcao : var.regiao
}

data "azurerm_client_config" "atual" {}

# Estável enquanto o ambiente existe; muda a cada recriação, o que evita colisão com um cofre
# ainda retido depois do `destroy`.
resource "random_string" "sufixo" {
  length  = 6
  upper   = false
  special = false
}

# Senhas geradas aqui e guardadas só no cofre; nenhuma aparece nas saídas.
resource "random_password" "banco" {
  for_each         = toset(["admin", "simulador", "debezium", "flink"])
  length           = 32
  special          = true
  override_special = "-_"
}

resource "azurerm_resource_group" "this" {
  name     = "rg-creditpulse"
  location = var.regiao
  tags     = local.tags
}

module "monitor" {
  source = "./modules/monitor"

  nome                = "log-creditpulse-${local.s}"
  resource_group_name = azurerm_resource_group.this.name
  regiao              = azurerm_resource_group.this.location
  tags                = local.tags
}

module "postgres" {
  source = "./modules/postgres"

  nome                = "psql-creditpulse-${local.s}"
  resource_group_name = azurerm_resource_group.this.name
  regiao              = azurerm_resource_group.this.location
  ip_local            = var.ip_local
  admin_senha         = random_password.banco["admin"].result
  workspace_id        = module.monitor.id
  tags                = local.tags
}

module "storage" {
  source = "./modules/storage"

  nome                = "stcpdl${local.s}"
  resource_group_name = azurerm_resource_group.this.name
  regiao              = azurerm_resource_group.this.location
  operador_object_id  = data.azurerm_client_config.atual.object_id
  tags                = local.tags
}

module "keyvault" {
  source = "./modules/keyvault"

  nome                = "kv-creditpulse-${local.s}"
  resource_group_name = azurerm_resource_group.this.name
  regiao              = azurerm_resource_group.this.location
  tenant_id           = data.azurerm_client_config.atual.tenant_id
  operador_object_id  = data.azurerm_client_config.atual.object_id
  ip_local            = var.ip_local
  segredos = {
    pg-admin-senha     = random_password.banco["admin"].result
    pg-simulador-senha = random_password.banco["simulador"].result
    pg-debezium-senha  = random_password.banco["debezium"].result
    # Fase 3: papel flink_writer do banco serving.
    pg-flink-senha = random_password.banco["flink"].result
    # Fase 3: senha do service principal do Flink no data lake.
    flink-sp-segredo = module.identidade_flink.segredo
  }
  tags = local.tags
}

# Fase 3: identidade do sink Parquet, com papel só no container bronze.
module "identidade_flink" {
  source = "./modules/identidade_flink"

  nome             = "sp-creditpulse-flink-${local.s}"
  escopo_container = module.storage.bronze_id
}

module "eventgrid" {
  source = "./modules/eventgrid"

  nome                = "evgt-creditpulse-alertas-${local.s}"
  resource_group_name = azurerm_resource_group.this.name
  regiao              = azurerm_resource_group.this.location
  tags                = local.tags
}

module "function" {
  source = "./modules/function"

  nome                = "func-creditpulse-${local.s}"
  nome_storage        = "stcpfn${local.s}"
  resource_group_name = azurerm_resource_group.this.name
  regiao              = local.regiao_funcao
  workspace_id        = module.monitor.id
  tags                = local.tags
}

module "budget" {
  source = "./modules/budget"

  nome              = "orcamento-creditpulse"
  resource_group_id = azurerm_resource_group.this.id
  email_alerta      = var.email_alerta
  valor_usd         = var.orcamento_usd
}
