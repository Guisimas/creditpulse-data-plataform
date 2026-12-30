# Ambiente de nuvem: servidor Postgres com os bancos `oltp` e `serving`, data lake, cofre de
# segredos, tópico do Event Grid, Function App, Log Analytics e orçamento (fase 1); identidade
# do Flink (fase 3); papéis do consumo, identidade do relay, configuração da função de envio e
# assinatura dos alertas (fase 4); identidades do caminho analítico e papel do firewall (fase 6).

locals {
  tags = {
    projeto = "creditpulse"
    fase    = "4"
  }
  s             = random_string.sufixo.result
  regiao_funcao = var.regiao_funcao != "" ? var.regiao_funcao : var.regiao
  # Quem recebe os papéis de operação. Por padrão, quem está rodando o Terraform.
  operador_object_id = var.operador_object_id != "" ? var.operador_object_id : data.azurerm_client_config.atual.object_id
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
# Fase 4: `api` (api_reader), `powerbi` (powerbi_reader) e `alerta_envio` (função de envio).
# Fase 6: `databricks` (databricks_writer, caminho analítico).
resource "random_password" "banco" {
  for_each         = toset(["admin", "simulador", "debezium", "flink", "api", "powerbi", "alerta_envio", "databricks"])
  length           = 32
  special          = true
  override_special = "-_"
}

# Fase 4: chave de demonstração da API. A API conhece só o SHA-256 dela.
resource "random_password" "api_chave_demo" {
  length  = 40
  special = false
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
  # Fase 4: a função de envio alcança o `serving` sem rede virtual (regra "serviços do Azure").
  liberar_servicos_azure = true
  workspace_id           = module.monitor.id
  tags                   = local.tags
}

module "storage" {
  source = "./modules/storage"

  nome                = "stcpdl${local.s}"
  resource_group_name = azurerm_resource_group.this.name
  regiao              = azurerm_resource_group.this.location
  operador_object_id  = local.operador_object_id
  tags                = local.tags
}

module "keyvault" {
  source = "./modules/keyvault"

  nome                = "kv-creditpulse-${local.s}"
  resource_group_name = azurerm_resource_group.this.name
  regiao              = azurerm_resource_group.this.location
  tenant_id           = data.azurerm_client_config.atual.tenant_id
  operador_object_id  = local.operador_object_id
  ip_local            = var.ip_local
  segredos = {
    pg-admin-senha     = random_password.banco["admin"].result
    pg-simulador-senha = random_password.banco["simulador"].result
    pg-debezium-senha  = random_password.banco["debezium"].result
    # Fase 3: papel flink_writer do banco serving.
    pg-flink-senha = random_password.banco["flink"].result
    # Fase 3: senha do service principal do Flink no data lake.
    flink-sp-segredo = module.identidade_flink.segredo
    # Fase 4: papéis do consumo, chave da API, webhook do canal e senha do relay.
    pg-api-senha            = random_password.banco["api"].result
    pg-powerbi-senha        = random_password.banco["powerbi"].result
    pg-alerta-envio-senha   = random_password.banco["alerta_envio"].result
    api-chave-demo          = random_password.api_chave_demo.result
    discord-webhook-alertas = var.discord_webhook_alertas
    relay-sp-segredo        = module.identidade_relay.segredo
    # Fase 6: escritor do caminho analítico e senhas dos service principals de leitura do data
    # lake e do firewall.
    pg-databricks-senha  = random_password.banco["databricks"].result
    analitico-sp-segredo = module.identidade_analitico.segredo
    firewall-sp-segredo  = module.identidade_firewall.segredo
  }
  tags = local.tags
}

# Fase 3: identidade do sink Parquet, com papel só no container bronze.
module "identidade_flink" {
  source = "./modules/identidade_servico"

  nome            = "sp-creditpulse-flink-${local.s}"
  escopo          = module.storage.bronze_id
  papel           = "Storage Blob Data Contributor"
  descricao_senha = "flink-adls"
}

# Fase 4: o módulo da identidade passou a ser genérico; o state só muda de endereço.
moved {
  from = module.identidade_flink.azurerm_role_assignment.bronze
  to   = module.identidade_flink.azurerm_role_assignment.this
}

# Fase 4: identidade do relay dos alertas, que só publica no tópico.
module "identidade_relay" {
  source = "./modules/identidade_servico"

  nome            = "sp-creditpulse-relay-${local.s}"
  escopo          = module.eventgrid.id
  papel           = "EventGrid Data Sender"
  descricao_senha = "relay-eventgrid"
}

# Fase 6: o caminho analítico só lê o histórico do container bronze.
module "identidade_analitico" {
  source = "./modules/identidade_servico"

  nome            = "sp-creditpulse-analitico-${local.s}"
  escopo          = module.storage.bronze_id
  papel           = "Storage Blob Data Reader"
  descricao_senha = "analitico-adls"
}

# Fase 6: a VM abre a regra do firewall só durante a carga diária. O papel só lê o servidor e lê,
# cria e apaga regras de firewall; nada de banco, configuração ou senha do administrador.
resource "azurerm_role_definition" "firewall" {
  name        = "CreditPulse firewall do Postgres ${local.s}"
  scope       = module.postgres.id
  description = "Lê o servidor e lê, cria e apaga regras de firewall (carga diária do analítico)."

  permissions {
    actions = [
      "Microsoft.DBforPostgreSQL/flexibleServers/read",
      "Microsoft.DBforPostgreSQL/flexibleServers/firewallRules/read",
      "Microsoft.DBforPostgreSQL/flexibleServers/firewallRules/write",
      "Microsoft.DBforPostgreSQL/flexibleServers/firewallRules/delete",
    ]
    not_actions = []
  }

  assignable_scopes = [module.postgres.id]
}

module "identidade_firewall" {
  source = "./modules/identidade_servico"

  nome            = "sp-creditpulse-firewall-${local.s}"
  escopo          = module.postgres.id
  papel           = azurerm_role_definition.firewall.name
  papel_id        = azurerm_role_definition.firewall.role_definition_resource_id
  descricao_senha = "firewall-postgres"
}

module "eventgrid" {
  source = "./modules/eventgrid"

  nome                = "evgt-creditpulse-alertas-${local.s}"
  resource_group_name = azurerm_resource_group.this.name
  regiao              = azurerm_resource_group.this.location
  # Fase 4: só depois de `make funcao-publicar`, que passa `-var assinatura_alertas=true`.
  assinatura_alertas = var.assinatura_alertas
  function_app_id    = module.function.id
  tags               = local.tags
}

module "function" {
  source = "./modules/function"

  nome                = "func-creditpulse-${local.s}"
  nome_storage        = "stcpfn${local.s}"
  resource_group_name = azurerm_resource_group.this.name
  regiao              = local.regiao_funcao
  workspace_id        = module.monitor.id
  # Fase 4: banco com o papel exclusivo da função e o webhook do canal.
  configuracao = {
    PG_HOST                 = module.postgres.host
    PG_BANCO_SERVING        = "serving"
    PG_ALERTA_ENVIO_USUARIO = "alerta_envio"
    PG_ALERTA_ENVIO_SENHA   = random_password.banco["alerta_envio"].result
    DISCORD_WEBHOOK_URL     = var.discord_webhook_alertas
  }
  tags = local.tags
}

module "budget" {
  source = "./modules/budget"

  nome              = "orcamento-creditpulse"
  resource_group_id = azurerm_resource_group.this.id
  email_alerta      = var.email_alerta
  valor_usd         = var.orcamento_usd
}
