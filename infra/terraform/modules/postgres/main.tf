# Servidor Postgres da fase: B1MS com 32 GiB (oferta gratuita de 12 meses), bancos `oltp` e
# `serving`, replicação lógica ligada, TLS obrigatório e firewall só para o IP local
# (research R5, R6; FR-006, FR-008). Não existe variável que abra regra ampla.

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
    # monitoramento do slot na fase 2 (research R5).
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
  value = {
    (azurerm_postgresql_flexible_server_firewall_rule.ip_local.name) = {
      inicio = azurerm_postgresql_flexible_server_firewall_rule.ip_local.start_ip_address
      fim    = azurerm_postgresql_flexible_server_firewall_rule.ip_local.end_ip_address
    }
  }
}
