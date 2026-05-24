output "raw_bucket" {
  value = module.s3.raw_bucket_id
}

output "staged_bucket" {
  value = module.s3.staged_bucket_id
}

output "output_bucket" {
  value = module.s3.output_bucket_id
}

output "quarantine_bucket" {
  value = module.s3.quarantine_bucket_id
}

output "glue_database" {
  value = module.glue.database_name
}

output "glue_role_arn" {
  value = module.iam.glue_role_arn
}

output "sns_topic_arn" {
  value = module.monitoring.sns_topic_arn
}
