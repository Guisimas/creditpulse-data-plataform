terraform {
  required_version = ">= 1.9"

  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 4.0"
    }
    azuread = {
      source  = "hashicorp/azuread"
      version = "~> 3.0"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.6"
    }
  }

  # State local nesta fase (plan.md, Complexity Tracking); a fase 1 cria o backend remoto.
  backend "local" {}
}

provider "azurerm" {
  features {}
  subscription_id = var.subscription_id
  # A conta de armazenamento não aceita chave de acesso (FR-016, FR-019).
  storage_use_azuread = true
}

provider "azuread" {}
