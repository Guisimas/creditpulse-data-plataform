# Servidor Postgres da fase: B1MS com 32 GiB (oferta gratuita de 12 meses), bancos `oltp` e
# `serving`, replicação lógica ligada, TLS obrigatório e firewall para o IP local.
# A única regra além dela é a dos serviços do Azure (fase 4, `liberar_servicos_azure`), que a
# função de envio dos alertas usa sem rede virtual; nenhuma variável abre faixa de IP da internet.

variable "nome" {
  type = string
}

variable "resource_group_name" {
  type = string
}

variable "regiao" {
  type = string
}

variable "ip_local" {
  type = string
}

variable "admin_senha" {
  type      = string
  sensitive = true
}

variable "liberar_servicos_azure" {
  description = "Cria a regra 0.0.0.0–0.0.0.0, que libera os serviços do Azure (Function sem rede virtual)."
  type        = bool
  default     = false
}

variable "workspace_id" {
  type = string
}

variable "tags" {
  type = map(string)
}

locals {
  parametros = {
    wal_level                = "logical"
    max_replication_slots    = "10"
    max_wal_senders          = "10"
    require_secure_transport = "on"
    # max_slot_wal_keep_size seria a proteção contra slot abandonado (lição da V3), mas o Azure o
    # declara somente leitura (ReadOnlyParameter, 1º apply em 2026-12-11): o risco fica com o
    # monitoramento do slot na fase 2.
  }
}

resource "azurerm_postgresql_flexible_server" "this" {
  name                          = var.nome
  resource_group_name           = var.resource_group_name
  location                      = var.regiao
  version                       = "16"
  sku_name                      = "B_Standard_B1ms"
  storage_mb                    = 32768
  auto_grow_enabled             = false
  backup_retention_days         = 7
  geo_redundant_backup_enabled  = false
  administrator_login           = "cpadmin"
  administrator_password        = var.admin_senha
  public_network_access_enabled = true
  tags                          = var.tags

  lifecycle {
    ignore_changes = [zone]
  }
}

resource "azurerm_postgresql_flexible_server_database" "this" {
  for_each  = toset(["oltp", "serving"])
  name      = each.key
  server_id = azurerm_postgresql_flexible_server.this.id
  charset   = "UTF8"
  collation = "en_US.utf8"
}

resource "azurerm_postgresql_flexible_server_configuration" "this" {
  for_each  = local.parametros
  name      = each.key
  server_id = azurerm_postgresql_flexible_server.this.id
  value     = each.value
}

resource "azurerm_postgresql_flexible_server_firewall_rule" "ip_local" {
  name             = "ip-local"
  server_id        = azurerm_postgresql_flexible_server.this.id
  start_ip_address = var.ip_local
  end_ip_address   = var.ip_local
}

# Regra especial do Azure: 0.0.0.0–0.0.0.0 libera os serviços da própria nuvem (não a internet).
# Fica ligada enquanto o ambiente existe e some no `infra-down`; o acesso ainda exige TLS e a senha
# do papel `alerta_envio`.
resource "azurerm_postgresql_flexible_server_firewall_rule" "servicos_azure" {
  count            = var.liberar_servicos_azure ? 1 : 0
  name             = "AllowAllAzureServicesAndResourcesWithinAzureIps"
  server_id        = azurerm_postgresql_flexible_server.this.id
  start_ip_address = "0.0.0.0"
  end_ip_address   = "0.0.0.0"
}

resource "azurerm_monitor_diagnostic_setting" "logs" {
  name                       = "logs-para-log-analytics"
  target_resource_id         = azurerm_postgresql_flexible_server.this.id
  log_analytics_workspace_id = var.workspace_id

  enabled_log {
    category = "PostgreSQLLogs"
  }
}

output "host" {
  value = azurerm_postgresql_flexible_server.this.fqdn
}

# Fase 6: o papel do firewall vale só neste servidor.
output "id" {
  value = azurerm_postgresql_flexible_server.this.id
}

output "nome" {
  value = azurerm_postgresql_flexible_server.this.name
}

output "admin_usuario" {
  value = azurerm_postgresql_flexible_server.this.administrator_login
}

output "bancos" {
  value = sort(keys(azurerm_postgresql_flexible_server_database.this))
}

output "parametros" {
  value = local.parametros
}

output "regras_firewall" {
  value = merge(
    {
      (azurerm_postgresql_flexible_server_firewall_rule.ip_local.name) = {
        inicio = azurerm_postgresql_flexible_server_firewall_rule.ip_local.start_ip_address
        fim    = azurerm_postgresql_flexible_server_firewall_rule.ip_local.end_ip_address
      }
    },
    {
      for regra in azurerm_postgresql_flexible_server_firewall_rule.servicos_azure :
      regra.name => { inicio = regra.start_ip_address, fim = regra.end_ip_address }
    },
  )
}
