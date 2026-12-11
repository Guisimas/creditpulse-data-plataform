# Saídas sensíveis ficam marcadas e não aparecem no terminal; os scripts de `spikes/` as leem
# com `terraform output -json` sem imprimi-las.

output "resource_group" {
  value = azurerm_resource_group.spike.name
}

output "regiao" {
  value = azurerm_resource_group.spike.location
}

output "postgres_host" {
  value = var.criar_banco ? module.postgres[0].host : null
}

output "postgres_admin_usuario" {
  value = var.criar_banco ? module.postgres[0].admin_usuario : null
}

output "postgres_admin_senha" {
  value     = var.criar_banco ? module.postgres[0].admin_senha : null
  sensitive = true
}

output "databricks_spike_senha" {
  value     = var.criar_banco ? module.postgres[0].databricks_spike_senha : null
  sensitive = true
}

output "debezium_spike_senha" {
  value     = var.criar_banco ? module.postgres[0].debezium_spike_senha : null
  sensitive = true
}

output "storage_conta" {
  value = module.storage.conta
}

output "storage_container" {
  value = module.storage.container
}

output "sp_client_id" {
  value = module.identidade_spike.client_id
}

output "sp_tenant_id" {
  value = module.identidade_spike.tenant_id
}

output "sp_client_secret" {
  value     = module.identidade_spike.client_secret
  sensitive = true
}
