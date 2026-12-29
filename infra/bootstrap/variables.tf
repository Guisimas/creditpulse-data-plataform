variable "subscription_id" {
  description = "Assinatura do Azure (vem do `az login`)."
  type        = string
}

variable "regiao" {
  description = "Região do storage do state."
  type        = string
  default     = "brazilsouth"
}

variable "repositorio_ci" {
  description = "Repositório que pode usar a identidade do CI, no formato do token do GitHub (dono@id/nome@id)."
  type        = string
  default     = "Guisimas@69769098/creditpulse-data-plataform@1493166220"

  validation {
    condition     = can(regex("^[^/@:*]+@[0-9]+/[^/@:*]+@[0-9]+$", var.repositorio_ci))
    error_message = "repositorio_ci precisa ser dono@id/nome@id, sem curinga."
  }
}
