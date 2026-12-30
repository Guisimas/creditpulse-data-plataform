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
  # Fase 4: URL de formato válido, só de teste.
  discord_webhook_alertas = "https://discord.com/api/webhooks/123456789/token-de-teste_abc"
}

run "firewall_so_para_o_ip_local_e_os_servicos_azure" {
  command = plan

  assert {
    condition     = toset(keys(module.postgres.regras_firewall)) == toset(["ip-local", "AllowAllAzureServicesAndResourcesWithinAzureIps"])
    error_message = "O banco só pode ter as regras ip-local e a dos serviços do Azure (fase 4)."
  }

  assert {
    condition     = module.postgres.regras_firewall["AllowAllAzureServicesAndResourcesWithinAzureIps"].inicio == "0.0.0.0" && module.postgres.regras_firewall["AllowAllAzureServicesAndResourcesWithinAzureIps"].fim == "0.0.0.0"
    error_message = "A regra dos serviços do Azure precisa ser 0.0.0.0–0.0.0.0, que não abre a internet."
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
    condition     = module.keyvault.nomes_segredos == tolist(["analitico-sp-segredo", "api-chave-demo", "discord-webhook-alertas", "firewall-sp-segredo", "flink-sp-segredo", "pg-admin-senha", "pg-alerta-envio-senha", "pg-api-senha", "pg-databricks-senha", "pg-debezium-senha", "pg-flink-senha", "pg-powerbi-senha", "pg-simulador-senha", "relay-sp-segredo"])
    error_message = "As senhas dos papéis, a chave da API, o webhook e as senhas dos service principals precisam ir para o cofre (fase 4)."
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

run "webhook_invalido_e_recusado" {
  command = plan

  variables {
    discord_webhook_alertas = "https://example.com/hook"
  }

  expect_failures = [var.discord_webhook_alertas]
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

# Fase 4: topo em CloudEvents, função com 512 MB e com a configuração do envio, e a assinatura só
# depois de publicar o código.
run "consumo_sem_assinatura_por_padrao" {
  command = plan

  assert {
    condition     = module.eventgrid.esquema_entrada == "CloudEventSchemaV1_0"
    error_message = "O tópico precisa aceitar CloudEvents 1.0."
  }

  assert {
    condition     = length(module.eventgrid.assinaturas) == 0
    error_message = "Sem `assinatura_alertas`, o tópico não pode ter assinatura (a função ainda não existe)."
  }

  assert {
    condition     = module.function.memoria_mb == 512
    error_message = "A Function precisa de 512 MB."
  }

  assert {
    condition     = module.function.nomes_configuracao == tolist(["DISCORD_WEBHOOK_URL", "PG_ALERTA_ENVIO_SENHA", "PG_ALERTA_ENVIO_USUARIO", "PG_BANCO_SERVING", "PG_HOST"])
    error_message = "A Function precisa receber só o banco com o papel alerta_envio e o webhook."
  }

  assert {
    condition     = module.function.storage_por_identidade
    error_message = "O AzureWebJobsStorage precisa ficar vazio: a cadeia com chave tem precedência e o host não sobe."
  }
}

run "assinatura_dos_alertas_quando_pedida" {
  command = plan

  variables {
    assinatura_alertas = true
  }

  override_resource {
    target          = module.function.azurerm_function_app_flex_consumption.this
    override_during = plan
    values = {
      id = "/subscriptions/00000000-0000-0000-0000-000000000003/resourceGroups/rg/providers/Microsoft.Web/sites/func"
    }
  }

  assert {
    condition     = length(module.eventgrid.assinaturas) == 1
    error_message = "Com `assinatura_alertas`, o tópico precisa de uma assinatura."
  }

  assert {
    condition     = endswith(module.eventgrid.assinaturas[0].destino, "/functions/enviar_alerta")
    error_message = "A assinatura precisa entregar à função enviar_alerta."
  }

  assert {
    condition     = module.eventgrid.assinaturas[0].lote == 1 && module.eventgrid.assinaturas[0].tentativas == 10 && module.eventgrid.assinaturas[0].vida_minutos == 10
    error_message = "A assinatura precisa de um evento por vez, 10 tentativas e 10 min de vida."
  }

  assert {
    condition     = module.eventgrid.assinaturas[0].esquema_entrega == "CloudEventSchemaV1_0"
    error_message = "A entrega precisa ser em CloudEvents 1.0."
  }
}

run "identidade_relay_so_publica_no_topico" {
  command = plan

  override_resource {
    target          = module.eventgrid.azurerm_eventgrid_topic.this
    override_during = plan
    values = {
      id       = "/subscriptions/00000000-0000-0000-0000-000000000003/resourceGroups/rg/providers/Microsoft.EventGrid/topics/evgt"
      endpoint = "https://evgt.brazilsouth-1.eventgrid.azure.net/api/events"
    }
  }

  override_resource {
    target          = module.identidade_relay.azuread_application.this
    override_during = plan
    values = {
      id        = "/applications/22222222-2222-3333-4444-666666666666"
      client_id = "22222222-2222-3333-4444-555555555555"
    }
  }

  override_resource {
    target          = module.identidade_relay.azuread_application_password.this
    override_during = plan
    values = {
      value    = "segredo-relay-de-teste"
      end_date = "2099-01-01T00:00:00Z"
    }
  }

  assert {
    condition     = module.identidade_relay.escopo_papel == module.eventgrid.id
    error_message = "O papel do relay precisa ter como escopo só o tópico."
  }

  assert {
    condition     = module.identidade_relay.papel == "EventGrid Data Sender"
    error_message = "O relay só pode publicar no tópico."
  }

  assert {
    condition     = !contains([output.relay_sp_client_id, output.relay_sp_tenant_id, output.eventgrid_topico_endpoint], "segredo-relay-de-teste")
    error_message = "Nenhuma saída pode expor a senha do service principal do relay."
  }

  assert {
    condition     = !contains([output.relay_sp_client_id, output.relay_sp_tenant_id, output.eventgrid_topico_endpoint], var.discord_webhook_alertas)
    error_message = "Nenhuma saída pode expor o webhook do canal."
  }
}

# Fase 6: o caminho analítico só lê o container bronze; o service principal do firewall só mexe nas
# regras de firewall do servidor Postgres, e nenhuma saída expõe as senhas.
run "identidades_do_analitico_com_menor_privilegio" {
  command = plan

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
    target          = module.postgres.azurerm_postgresql_flexible_server.this
    override_during = plan
    values = {
      id   = "/subscriptions/00000000-0000-0000-0000-000000000003/resourceGroups/rg-creditpulse/providers/Microsoft.DBforPostgreSQL/flexibleServers/psql-creditpulse-teste1"
      name = "psql-creditpulse-teste1"
    }
  }

  override_resource {
    target          = azurerm_role_definition.firewall
    override_during = plan
    values = {
      role_definition_resource_id = "/subscriptions/00000000-0000-0000-0000-000000000003/providers/Microsoft.Authorization/roleDefinitions/77777777-0000-0000-0000-000000000000"
    }
  }

  override_resource {
    target          = module.identidade_analitico.azuread_application.this
    override_during = plan
    values = {
      id        = "/applications/21111111-2222-3333-4444-666666666666"
      client_id = "21111111-2222-3333-4444-555555555555"
    }
  }

  override_resource {
    target          = module.identidade_analitico.azuread_application_password.this
    override_during = plan
    values = {
      value    = "segredo-analitico-de-teste"
      end_date = "2099-01-01T00:00:00Z"
    }
  }

  override_resource {
    target          = module.identidade_firewall.azuread_application.this
    override_during = plan
    values = {
      id        = "/applications/31111111-2222-3333-4444-666666666666"
      client_id = "31111111-2222-3333-4444-555555555555"
    }
  }

  override_resource {
    target          = module.identidade_firewall.azuread_application_password.this
    override_during = plan
    values = {
      value    = "segredo-firewall-de-teste"
      end_date = "2099-01-01T00:00:00Z"
    }
  }

  assert {
    condition     = module.identidade_analitico.escopo_papel == module.storage.bronze_id
    error_message = "A leitura do analítico precisa ter como escopo só o container bronze."
  }

  assert {
    condition     = module.identidade_analitico.papel == "Storage Blob Data Reader"
    error_message = "O analítico só lê o data lake (Storage Blob Data Reader)."
  }

  assert {
    condition     = module.identidade_firewall.escopo_papel == module.postgres.id
    error_message = "O papel do firewall vale só no servidor Postgres, nunca no grupo."
  }

  assert {
    condition     = toset(azurerm_role_definition.firewall.permissions[0].actions) == toset(["Microsoft.DBforPostgreSQL/flexibleServers/read", "Microsoft.DBforPostgreSQL/flexibleServers/firewallRules/read", "Microsoft.DBforPostgreSQL/flexibleServers/firewallRules/write", "Microsoft.DBforPostgreSQL/flexibleServers/firewallRules/delete"])
    error_message = "O papel do firewall só lê o servidor e lê, cria e apaga regras de firewall."
  }

  assert {
    condition     = length(coalesce(azurerm_role_definition.firewall.permissions[0].data_actions, [])) == 0
    error_message = "O papel do firewall não tem ação de dados."
  }

  assert {
    condition     = azurerm_role_definition.firewall.assignable_scopes == tolist([module.postgres.id])
    error_message = "O papel do firewall só pode ser atribuído no servidor Postgres."
  }

  assert {
    condition     = output.pg_servidor == "psql-creditpulse-teste1"
    error_message = "O orquestrador precisa do nome do servidor."
  }

  assert {
    condition     = !anytrue([for s in [output.analitico_sp_client_id, output.firewall_sp_client_id, output.pg_servidor, output.adls_conta] : contains(["segredo-analitico-de-teste", "segredo-firewall-de-teste"], s)])
    error_message = "Nenhuma saída pode expor as senhas dos service principals do analítico."
  }
}
