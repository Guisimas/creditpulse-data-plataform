output "resource_group" {
  value = azurerm_resource_group.tfstate.name
}

output "conta" {
  value = azurerm_storage_account.tfstate.name
}

output "container" {
  value = azurerm_storage_container.tfstate.name
}
