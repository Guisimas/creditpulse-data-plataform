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

variables {
  subscription_id = "00000000-0000-0000-0000-000000000003"
  ip_local        = "203.0.113.10"
  email_alerta    = "alerta@example.com"
}

run "firewall_so_para_o_ip_local" {
  command = plan

  assert {
    condition     = tolist(keys(module.postgres.regras_firewall)) == tolist(["ip-local"])
    error_message = "O banco só pode ter a regra de firewall ip-local (FR-006)."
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
    error_message = "O servidor precisa ter os bancos oltp e serving (FR-001)."
  }

  assert {
    condition     = module.postgres.parametros["wal_level"] == "logical" && module.postgres.parametros["max_replication_slots"] == "10" && module.postgres.parametros["max_wal_senders"] == "10"
    error_message = "Replicação lógica e slots precisam estar configurados (FR-008)."
  }

  assert {
    condition     = module.postgres.parametros["require_secure_transport"] == "on"
    error_message = "TLS precisa ser obrigatório (FR-006)."
  }
}

run "segredos_e_recursos_das_fases_seguintes" {
  command = plan

  assert {
    condition     = module.keyvault.nomes_segredos == tolist(["pg-admin-senha", "pg-debezium-senha", "pg-simulador-senha"])
    error_message = "As três senhas precisam ir para o cofre (FR-005)."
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
    error_message = "O orçamento padrão precisa ser US$ 5 (FR-007)."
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
