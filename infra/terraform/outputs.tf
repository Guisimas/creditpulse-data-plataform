# Só nomes e endereços; senhas ficam no cofre e chegam ao `.env` pelo `make env`.
# Um teste em infra/tests confere que nenhuma saída expõe segredo.

output "resource_group" {
  value = azurerm_resource_group.this.name
}

output "pg_host" {
  value = module.postgres.host
}

output "pg_admin_usuario" {
  value = module.postgres.admin_usuario
}

output "key_vault_uri" {
  value = module.keyvault.uri
}

output "key_vault_nome" {
  value = module.keyvault.nome
}

output "adls_conta" {
  value = module.storage.conta
}

output "eventgrid_topico_endpoint" {
  value = module.eventgrid.endpoint
}

output "function_app_nome" {
  value = module.function.nome
}

# Fase 3: identificadores do service principal do Flink; o segredo fica no cofre
# (`flink-sp-segredo`) e o vencimento serve ao aviso do `make env`.
output "flink_sp_client_id" {
  value = module.identidade_flink.client_id
}

output "flink_sp_tenant_id" {
  value = data.azurerm_client_config.atual.tenant_id
}

output "flink_sp_vencimento" {
  value = module.identidade_flink.vencimento
}

# Fase 4: identificadores do service principal do relay; o segredo fica no cofre
# (`relay-sp-segredo`).
output "relay_sp_client_id" {
  value = module.identidade_relay.client_id
}

output "relay_sp_tenant_id" {
  value = data.azurerm_client_config.atual.tenant_id
}

output "relay_sp_vencimento" {
  value = module.identidade_relay.vencimento
}
