# Tópico do barramento de eventos para os alertas: só autenticação por Entra ID (o relay publica
# com o papel EventGrid Data Sender) e eventos no formato CloudEvents 1.0 (fase 4).
# A assinatura que entrega cada evento à função de envio só existe com `assinatura_alertas`:
# o Event Grid valida o destino na criação, então ela vem depois da publicação do código.

variable "nome" {
  type = string
}

variable "resource_group_name" {
  type = string
}

variable "regiao" {
  type = string
}

variable "assinatura_alertas" {
  description = "Cria a assinatura para a função `enviar_alerta` (só depois de publicar o código)."
  type        = bool
  default     = false
}

variable "function_app_id" {
  description = "Id da Function App que recebe os eventos."
  type        = string
  default     = ""
}

variable "tags" {
  type = map(string)
}

resource "azurerm_eventgrid_topic" "this" {
  name                = var.nome
  resource_group_name = var.resource_group_name
  location            = var.regiao
  input_schema        = "CloudEventSchemaV1_0"
  local_auth_enabled  = false
  tags                = var.tags
}

# Um evento por invocação; 10 tentativas em até 10 min. Sem dead-letter: o alerta que o Event Grid
# abandona continua `pendente` e a varredura da função o marca `falhou` (`nao_entregue`).
resource "azurerm_eventgrid_event_subscription" "alertas" {
  count                 = var.assinatura_alertas ? 1 : 0
  name                  = "enviar-alerta"
  scope                 = azurerm_eventgrid_topic.this.id
  event_delivery_schema = "CloudEventSchemaV1_0"

  azure_function_endpoint {
    function_id                       = "${var.function_app_id}/functions/enviar_alerta"
    max_events_per_batch              = 1
    preferred_batch_size_in_kilobytes = 64
  }

  retry_policy {
    max_delivery_attempts = 10
    event_time_to_live    = 10
  }

  lifecycle {
    precondition {
      condition     = var.function_app_id != ""
      error_message = "A assinatura precisa do id da Function App."
    }
  }
}

output "id" {
  value = azurerm_eventgrid_topic.this.id
}

output "endpoint" {
  value = azurerm_eventgrid_topic.this.endpoint
}

output "autenticacao_local" {
  value = azurerm_eventgrid_topic.this.local_auth_enabled
}

output "esquema_entrada" {
  value = azurerm_eventgrid_topic.this.input_schema
}

output "assinaturas" {
  value = [for a in azurerm_eventgrid_event_subscription.alertas : {
    nome            = a.name
    destino         = a.azure_function_endpoint[0].function_id
    lote            = a.azure_function_endpoint[0].max_events_per_batch
    tentativas      = a.retry_policy[0].max_delivery_attempts
    vida_minutos    = a.retry_policy[0].event_time_to_live
    esquema_entrega = a.event_delivery_schema
  }]
}
