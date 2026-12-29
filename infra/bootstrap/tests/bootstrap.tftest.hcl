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

mock_provider "azuread" {
  mock_resource "azuread_application" {
    defaults = {
      id        = "/applications/00000000-0000-0000-0000-000000000004"
      client_id = "00000000-0000-0000-0000-000000000005"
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

run "identidade_do_ci_so_le_o_state_do_ambiente" {
  command = plan

  assert {
    condition = toset([for c in azuread_application_federated_identity_credential.ci : c.subject]) == toset([
      "repo:Guisimas@69769098/creditpulse-data-plataform@1493166220:pull_request",
      "repo:Guisimas@69769098/creditpulse-data-plataform@1493166220:ref:refs/heads/main",
    ])
    error_message = "Só os PRs e a main deste repositório podem usar a identidade."
  }

  assert {
    condition     = alltrue([for c in azuread_application_federated_identity_credential.ci : c.issuer == "https://token.actions.githubusercontent.com"])
    error_message = "O token precisa vir do GitHub."
  }

  assert {
    condition     = azurerm_role_assignment.ci.role_definition_name == "Storage Blob Data Reader" && azurerm_role_assignment.ci.condition_version == "2.0"
    error_message = "A identidade do CI só lê, e com condição."
  }

  assert {
    condition = (
      strcontains(azurerm_role_assignment.ci.condition, "blobs:path] StringEquals 'fundacao.tfstate'") &&
      strcontains(azurerm_role_assignment.ci.condition, "blobs:isCurrentVersion] BoolEquals true")
    )
    error_message = "A leitura vale só para o state do ambiente, na versão atual."
  }
}

run "repositorio_com_curinga_e_recusado" {
  command = plan

  variables {
    repositorio_ci = "Guisimas@69769098/*"
  }

  expect_failures = [var.repositorio_ci]
}
