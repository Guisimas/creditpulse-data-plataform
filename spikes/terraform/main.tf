resource "random_string" "sufixo" {
  length  = 6
  upper   = false
  special = false
}

resource "azurerm_resource_group" "spike" {
  name     = "rg-creditpulse-spike"
  location = var.regiao

  tags = {
    projeto = "creditpulse"
    fase    = "0"
  }
}

module "postgres" {
  source = "./modules/postgres"
  count  = var.criar_banco ? 1 : 0

  nome                    = "psql-creditpulse-spike-${random_string.sufixo.result}"
  resource_group_name     = azurerm_resource_group.spike.name
  regiao                  = azurerm_resource_group.spike.location
  ip_local                = var.ip_local
  acesso_amplo_temporario = var.acesso_amplo_temporario
}

module "storage" {
  source = "./modules/storage"

  nome                = "cpspike${random_string.sufixo.result}"
  resource_group_name = azurerm_resource_group.spike.name
  regiao              = azurerm_resource_group.spike.location
}

module "identidade_spike" {
  source = "./modules/identidade_spike"

  nome           = "creditpulse-spike"
  escopo_leitura = module.storage.container_id
  fim_da_fase    = var.fim_da_fase
}

module "budget" {
  source = "./modules/budget"

  resource_group_id = azurerm_resource_group.spike.id
  email_alerta      = var.email_alerta
}
