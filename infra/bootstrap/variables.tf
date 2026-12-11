variable "subscription_id" {
  description = "Assinatura do Azure (vem do `az login`)."
  type        = string
}

variable "regiao" {
  description = "Região do storage do state."
  type        = string
  default     = "brazilsouth"
}
