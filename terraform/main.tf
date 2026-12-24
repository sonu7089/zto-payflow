provider "aws" {
  region = var.region
}

module "iam" {
  source = "./modules/iam"
  prefix = var.prefix
}

module "s3" {
  source = "./modules/s3"
  prefix = var.prefix
}

module "glue" {
  source        = "./modules/glue"
  prefix        = var.prefix
  raw_bucket    = module.s3.raw_bucket_id
  staged_bucket = module.s3.staged_bucket_id
  output_bucket = module.s3.output_bucket_id
  role_arn      = module.iam.glue_role_arn
}

module "monitoring" {
  source         = "./modules/monitoring"
  prefix         = var.prefix
  glue_job_names = module.glue.job_names
}
