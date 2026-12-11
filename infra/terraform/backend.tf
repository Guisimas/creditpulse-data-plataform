# State remoto no storage criado por `infra/bootstrap` (FR-003). Conta, container e resource group
# vêm de `backend.hcl`, gerado pelo `make bootstrap` (fora do Git). O bloqueio contra execuções
# simultâneas é o lease do blob.
terraform {
  backend "azurerm" {
    use_azuread_auth = true
    key              = "fundacao.tfstate"
  }
}
