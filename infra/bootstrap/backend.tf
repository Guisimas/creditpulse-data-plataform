# Backend parcial: a primeira execução roda com `init -backend=false` (state local) e, depois de
# criar o storage, `infra.operar bootstrap` migra o state para cá com `backend.hcl` (gerado, fora
# do Git). Assim, nem o state do bootstrap fica só na máquina local.
terraform {
  backend "azurerm" {
    use_azuread_auth = true
    key              = "bootstrap.tfstate"
  }
}
