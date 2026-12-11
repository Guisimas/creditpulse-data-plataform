# Servidor Postgres da fase: B1MS com 32 GiB (oferta gratuita de 12 meses), bancos `oltp` e
# `serving`, replicação lógica ligada e TLS obrigatório (research R4, R5, R6).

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

variable "acesso_amplo_temporario" {
  type = bool
}

resource "random_password" "admin" {
  length           = 32
  special          = true
  override_special = "-_"
}

# Senhas dos usuários de teste, aplicadas pelo `make seed-spike` (FR-009, FR-011).
resource "random_password" "databricks_spike" {
  length           = 32
  special          = true
  override_special = "-_"
}

resource "random_password" "debezium_spike" {
  length           = 32
  special          = true
  override_special = "-_"
}

resource "azurerm_postgresql_flexible_server" "this" {
  name                          = var.nome
  resource_group_name           = var.resource_group_name
  location                      = var.regiao
  version                       = "16"
  sku_name                      = "B_Standard_B1ms"
  storage_mb                    = 32768
  backup_retention_days         = 7
  administrator_login           = "cpadmin"
  administrator_password        = random_password.admin.result
  public_network_access_enabled = true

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
  for_each = {
    wal_level                = "logical"
    max_replication_slots    = "10"
    max_wal_senders          = "10"
    require_secure_transport = "on"
  }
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

# Regra ampla só durante a sonda de rede e a V1, no máximo 60 min (FR-009).
resource "azurerm_postgresql_flexible_server_firewall_rule" "acesso_amplo" {
  count            = var.acesso_amplo_temporario ? 1 : 0
  name             = "acesso-amplo-temporario"
  server_id        = azurerm_postgresql_flexible_server.this.id
  start_ip_address = "0.0.0.0"
  end_ip_address   = "255.255.255.255"
}

output "host" {
  value = azurerm_postgresql_flexible_server.this.fqdn
}

output "admin_usuario" {
  value = azurerm_postgresql_flexible_server.this.administrator_login
}

output "admin_senha" {
  value     = random_password.admin.result
  sensitive = true
}

output "databricks_spike_senha" {
  value     = random_password.databricks_spike.result
  sensitive = true
}

output "debezium_spike_senha" {
  value     = random_password.debezium_spike.result
  sensitive = true
}
