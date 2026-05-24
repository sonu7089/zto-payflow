variable "prefix" {
  type        = string
  description = "Resource prefix"
}

variable "glue_job_names" {
  type        = list(string)
  description = "Glue Job names to monitor"
}
