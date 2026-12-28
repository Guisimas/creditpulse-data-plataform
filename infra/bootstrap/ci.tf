# Identidade do CI: o GitHub troca um token de curta duração com o Azure (OIDC), sem senha guardada.
# Ela só lê o state do ambiente, na versão atual, e não tem papel nenhum na assinatura (ADR 014,
# decisão 7).

locals {
  # O `sub` do token traz os números do dono e do repositório: recriar um com o mesmo nome não dá acesso.
  origens_ci = {
    pull-request = "repo:${var.repositorio_ci}:pull_request"
    main         = "repo:${var.repositorio_ci}:ref:refs/heads/main"
  }
  # Listar só mostra nomes, e o `terraform init` precisa disso. Ler o conteúdo exige as duas condições.
  condicao_ci = <<-EOT
    (
     (
      !(ActionMatches{'Microsoft.Storage/storageAccounts/blobServices/containers/blobs/read'} AND NOT SubOperationMatches{'Blob.List'})
     )
     OR
     (
      @Resource[Microsoft.Storage/storageAccounts/blobServices/containers/blobs:path] StringEquals 'fundacao.tfstate'
      AND
      @Resource[Microsoft.Storage/storageAccounts/blobServices/containers/blobs:isCurrentVersion] BoolEquals true
     )
    )
  EOT
}

resource "azuread_application" "ci" {
  display_name = "sp-creditpulse-ci"
}

resource "azuread_service_principal" "ci" {
  client_id = azuread_application.ci.client_id
}

resource "azuread_application_federated_identity_credential" "ci" {
  for_each = local.origens_ci

  application_id = azuread_application.ci.id
  display_name   = "github-${each.key}"
  issuer         = "https://token.actions.githubusercontent.com"
  audiences      = ["api://AzureADTokenExchange"]
  subject        = each.value
}

resource "azurerm_role_assignment" "ci" {
  scope                = azurerm_storage_container.tfstate.id
  role_definition_name = "Storage Blob Data Reader"
  principal_id         = azuread_service_principal.ci.object_id
  principal_type       = "ServicePrincipal"
  condition_version    = "2.0"
  condition            = local.condicao_ci
}
