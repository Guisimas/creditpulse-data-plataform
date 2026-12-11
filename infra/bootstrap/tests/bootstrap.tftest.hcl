# Regras do storage do state, sem acesso à nuvem (provider simulado).

mock_provider "azurerm" {
  mock_data "azurerm_client_config" {
    defaults = {
      tenant_id       = "00000000-0000-0000-0000-000000000001"
      object_id       = "00000000-0000-0000-0000-000000000002"
      subscription_id = "00000000-0000-0000-0000-000000000003"
    }
  }
}

variables {
  subscription_id = "00000000-0000-0000-0000-000000000003"
}

run "storage_do_state_protegido" {
  command = plan

  assert {
    condition     = azurerm_resource_group.tfstate.name == "rg-creditpulse-tfstate"
    error_message = "O resource group do state precisa ter o nome fixo (outra máquina o encontra por ele)."
  }

  assert {
    condition     = azurerm_storage_account.tfstate.shared_access_key_enabled == false
    error_message = "A conta do state não pode aceitar chave compartilhada."
  }

  assert {
    condition     = azurerm_storage_account.tfstate.min_tls_version == "TLS1_2"
    error_message = "A conta do state precisa exigir TLS 1.2."
  }

  assert {
    condition     = azurerm_storage_account.tfstate.allow_nested_items_to_be_public == false
    error_message = "A conta do state não pode permitir acesso anônimo."
  }

  assert {
    condition     = azurerm_storage_account.tfstate.blob_properties[0].versioning_enabled
    error_message = "O versionamento de blob precisa estar ligado."
  }

  assert {
    condition     = azurerm_storage_account.tfstate.blob_properties[0].delete_retention_policy[0].days == 7
    error_message = "O soft delete de blob precisa reter 7 dias."
  }

  assert {
    condition     = azurerm_storage_container.tfstate.name == "tfstate" && azurerm_storage_container.tfstate.container_access_type == "private"
    error_message = "O container do state precisa se chamar tfstate e ser privado."
  }
}
