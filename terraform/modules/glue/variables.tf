variable "prefix" {
  type        = string
  description = "Resource prefix"
}

variable "raw_bucket" {
  type        = string
  description = "Raw S3 bucket name"
}

variable "staged_bucket" {
  type        = string
  description = "Staged S3 bucket name"
}

variable "output_bucket" {
  type        = string
  description = "Output S3 bucket name"
}

variable "role_arn" {
  type        = string
  description = "Execution role ARN for Glue"
}
