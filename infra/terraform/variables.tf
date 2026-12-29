variable "subscription_id" {
  description = "Assinatura do Azure (vem do `az login`)."
  type        = string
}

variable "regiao" {
  description = "Região dos recursos (alternativa: eastus2)."
  type        = string
  default     = "brazilsouth"
}

variable "regiao_funcao" {
  description = "Região da Function App; vazio = a mesma de `regiao`."
  type        = string
  default     = ""
}

variable "ip_local" {
  description = "IP público da máquina local, único liberado no banco e no cofre."
  type        = string

  validation {
    condition     = can(regex("^(\\d{1,3}\\.){3}\\d{1,3}$", var.ip_local)) && can(cidrhost("${var.ip_local}/32", 0))
    error_message = "ip_local precisa ser um IPv4 válido, sem máscara."
  }
}

variable "email_alerta" {
  description = "E-mail que recebe o alerta de orçamento."
  type        = string

  validation {
    condition     = can(regex("^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$", var.email_alerta))
    error_message = "email_alerta precisa ser um e-mail válido."
  }
}

variable "orcamento_usd" {
  description = "Limite mensal do alerta de orçamento, em US$."
  type        = number
  default     = 5
}

# Fase 4
variable "discord_webhook_alertas" {
  description = "URL do webhook do canal de alertas no Discord (segredo; vem do `.env`)."
  type        = string
  sensitive   = true

  validation {
    condition     = can(regex("^https://(discord|discordapp)\\.com/api/webhooks/[0-9]+/[A-Za-z0-9_-]+$", var.discord_webhook_alertas))
    error_message = "discord_webhook_alertas precisa ser a URL de um webhook do Discord."
  }
}

variable "assinatura_alertas" {
  description = "Cria a assinatura do Event Grid para a função de envio (depois de publicar o código)."
  type        = bool
  default     = false
}

# Fase 5
variable "operador_object_id" {
  description = "Identidade que recebe os papéis de operação; vazio = quem roda o Terraform. O plano do CI informa a do state, senão a dele apareceria como troca de papéis."
  type        = string
  default     = ""
}
