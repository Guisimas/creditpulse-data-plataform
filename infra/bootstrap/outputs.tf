output "resource_group" {
  value = azurerm_resource_group.tfstate.name
}

output "conta" {
  value = azurerm_storage_account.tfstate.name
}

output "container" {
  value = azurerm_storage_container.tfstate.name
}

# Vão para os segredos do GitHub só para saírem mascarados nos logs: não são credenciais.
output "ci_client_id" {
  value = azuread_application.ci.client_id
}

output "ci_tenant_id" {
  value = data.azurerm_client_config.atual.tenant_id
}
