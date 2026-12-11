variable "subscription_id" {
  description = "Assinatura do Azure usada na fase (vem do `az login`)."
  type        = string
}

variable "regiao" {
  description = "Região dos recursos; alternativa: eastus2 (research R4)."
  type        = string
  default     = "brazilsouth"
}

variable "ip_local" {
  description = "IP público da máquina local, único liberado no firewall do banco (FR-009)."
  type        = string

  validation {
    condition     = can(cidrhost("${var.ip_local}/32", 0))
    error_message = "ip_local precisa ser um IPv4 válido."
  }
}

variable "acesso_amplo_temporario" {
  description = "Liga a regra 0.0.0.0–255.255.255.255 só durante a sonda e a V1 (FR-009)."
  type        = bool
  default     = false
}

variable "criar_banco" {
  description = "Liga e desliga o servidor de banco; false remove só o banco (FR-007)."
  type        = bool
  default     = true
}

variable "fim_da_fase" {
  description = "Fim da fase em RFC 3339: validade do segredo do service principal."
  type        = string

  validation {
    condition     = can(formatdate("YYYY", var.fim_da_fase))
    error_message = "fim_da_fase precisa estar no formato RFC 3339, ex.: 2027-01-31T23:59:59Z."
  }
}

variable "email_alerta" {
  description = "E-mail que recebe o alerta de orçamento."
  type        = string
}
