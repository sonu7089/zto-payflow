output "database_name" {
  value = aws_glue_catalog_database.payflow.name
}

output "job_names" {
  value = [
    aws_glue_job.stage1.name,
    aws_glue_job.stage2.name,
    aws_glue_job.stage3.name,
    aws_glue_job.stage4.name,
    aws_glue_job.stage5.name,
    aws_glue_job.stage6.name
  ]
}
