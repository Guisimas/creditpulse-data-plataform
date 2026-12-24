# Regras de segurança e de configuração do ambiente, sem acesso à nuvem (provider simulado).

mock_provider "azurerm" {
  mock_data "azurerm_client_config" {
    defaults = {
      tenant_id       = "00000000-0000-0000-0000-000000000001"
      object_id       = "00000000-0000-0000-0000-000000000002"
      subscription_id = "00000000-0000-0000-0000-000000000003"
    }
  }
}

mock_provider "time" {}

mock_provider "azuread" {}

variables {
  subscription_id = "00000000-0000-0000-0000-000000000003"
  ip_local        = "203.0.113.10"
  email_alerta    = "alerta@example.com"
}

run "firewall_so_para_o_ip_local" {
  command = plan

  assert {
    condition     = tolist(keys(module.postgres.regras_firewall)) == tolist(["ip-local"])
    error_message = "O banco só pode ter a regra de firewall ip-local."
  }

  assert {
    condition     = module.postgres.regras_firewall["ip-local"].inicio == "203.0.113.10" && module.postgres.regras_firewall["ip-local"].fim == "203.0.113.10"
    error_message = "A regra ip-local precisa liberar exatamente o IP local."
  }

  assert {
    condition     = module.keyvault.acesso_padrao_rede == "Deny"
    error_message = "O cofre precisa negar acesso de rede por padrão."
  }
}

run "banco_pronto_para_cdc_com_tls" {
  command = plan

  assert {
    condition     = module.postgres.bancos == tolist(["oltp", "serving"])
    error_message = "O servidor precisa ter os bancos oltp e serving."
  }

  assert {
    condition     = module.postgres.parametros["wal_level"] == "logical" && module.postgres.parametros["max_replication_slots"] == "10" && module.postgres.parametros["max_wal_senders"] == "10"
    error_message = "Replicação lógica e slots precisam estar configurados."
  }

  assert {
    condition     = module.postgres.parametros["require_secure_transport"] == "on"
    error_message = "TLS precisa ser obrigatório."
  }
}

run "segredos_e_recursos_das_fases_seguintes" {
  command = plan

  assert {
    condition     = module.keyvault.nomes_segredos == tolist(["flink-sp-segredo", "pg-admin-senha", "pg-debezium-senha", "pg-flink-senha", "pg-simulador-senha"])
    error_message = "As quatro senhas precisam ir para o cofre (fase 3)."
  }

  assert {
    condition     = module.storage.chave_compartilhada == false
    error_message = "O data lake não pode aceitar chave compartilhada."
  }

  assert {
    condition     = module.storage.containers == tolist(["bronze", "checkpoints"])
    error_message = "O data lake precisa dos containers bronze e checkpoints."
  }

  assert {
    condition     = module.eventgrid.autenticacao_local == false
    error_message = "O tópico do Event Grid só pode aceitar Entra ID."
  }

  assert {
    condition     = module.function.plano == "FC1"
    error_message = "A Function App precisa usar o plano Flex Consumption."
  }

  assert {
    condition     = module.monitor.cota_diaria_gb <= 0.15
    error_message = "A cota diária do Log Analytics precisa ficar nas camadas gratuitas."
  }
}

run "orcamento_padrao_de_5_dolares" {
  command = plan

  assert {
    condition     = module.budget.valor_usd == 5
    error_message = "O orçamento padrão precisa ser US$ 5."
  }

  assert {
    condition     = module.budget.alerta_previsto
    error_message = "O orçamento precisa alertar pelo gasto previsto em 100%."
  }
}

run "ip_local_invalido_e_recusado" {
  command = plan

  variables {
    ip_local = "0.0.0.0/0"
  }

  expect_failures = [var.ip_local]
}

# Fase 3: o service principal do Flink só tem papel no container bronze, e nenhuma
# saída expõe a senha dele (ela vai só para o cofre).
run "identidade_flink_so_no_container_bronze" {
  command = plan

  # O nome da conta ADLS sai do sufixo aleatório: fixado aqui, a saída `adls_conta` é conhecida
  # já no plan (no Terraform 1.11, sem isso, o assert não pode ser avaliado).
  override_resource {
    target          = random_string.sufixo
    override_during = plan
    values = {
      result = "teste1"
    }
  }

  override_resource {
    target          = module.storage.azurerm_storage_container.this["bronze"]
    override_during = plan
    values = {
      id = "/subscriptions/00000000-0000-0000-0000-000000000003/resourceGroups/rg/providers/Microsoft.Storage/storageAccounts/conta/blobServices/default/containers/bronze"
    }
  }

  override_resource {
    target          = module.identidade_flink.azuread_application.this
    override_during = plan
    values = {
      id        = "/applications/11111111-2222-3333-4444-666666666666"
      client_id = "11111111-2222-3333-4444-555555555555"
    }
  }

  override_resource {
    target          = module.identidade_flink.azuread_application_password.this
    override_during = plan
    values = {
      value    = "segredo-de-teste"
      end_date = "2099-01-01T00:00:00Z"
    }
  }

  assert {
    condition     = module.identidade_flink.escopo_papel == module.storage.bronze_id
    error_message = "O papel do Flink precisa ter como escopo só o container bronze."
  }

  assert {
    condition     = endswith(module.identidade_flink.escopo_papel, "/containers/bronze")
    error_message = "O escopo do papel do Flink precisa ser o container bronze, não a conta."
  }

  assert {
    condition     = module.identidade_flink.papel == "Storage Blob Data Contributor"
    error_message = "O Flink precisa do papel Storage Blob Data Contributor."
  }

  assert {
    condition     = !contains([output.flink_sp_client_id, output.flink_sp_tenant_id, output.adls_conta], "segredo-de-teste")
    error_message = "Nenhuma saída pode expor a senha do service principal do Flink."
  }
}
