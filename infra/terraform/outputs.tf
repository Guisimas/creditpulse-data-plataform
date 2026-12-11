# Só nomes e endereços; senhas ficam no cofre e chegam ao `.env` pelo `make env` (FR-005).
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
