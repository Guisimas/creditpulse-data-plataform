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
