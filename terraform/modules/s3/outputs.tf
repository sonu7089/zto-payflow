output "raw_bucket_id" {
  value = aws_s3_bucket.raw.id
}

output "staged_bucket_id" {
  value = aws_s3_bucket.staged.id
}

output "output_bucket_id" {
  value = aws_s3_bucket.output.id
}

output "quarantine_bucket_id" {
  value = aws_s3_bucket.quarantine.id
}
