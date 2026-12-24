resource "aws_glue_catalog_database" "payflow" {
  name = "${var.prefix}_payflow_database"
}

# 1. enriched_transactions
resource "aws_glue_catalog_table" "enriched_transactions" {
  name          = "enriched_transactions"
  database_name = aws_glue_catalog_database.payflow.name

  table_type = "EXTERNAL_TABLE"

  parameters = {
    "classification" = "parquet"
  }

  storage_descriptor {
    location      = "s3://${var.output_bucket}/enriched_transactions"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"

    ser_de_info {
      name                  = "parquet"
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }

    columns {
      name = "txn_id"
      type = "string"
    }
    columns {
      name = "user_id"
      type = "string"
    }
    columns {
      name = "merchant_id"
      type = "string"
    }
    columns {
      name = "amount"
      type = "decimal(18,2)"
    }
    columns {
      name = "currency"
      type = "string"
    }
    columns {
      name = "txn_timestamp"
      type = "timestamp"
    }
    columns {
      name = "dest_country"
      type = "string"
    }
  }

  partition_keys {
    name = "txn_date"
    type = "string"
  }
  partition_keys {
    name = "source_country"
    type = "string"
  }
}

# 2. user_daily_agg
resource "aws_glue_catalog_table" "user_daily_agg" {
  name          = "user_daily_agg"
  database_name = aws_glue_catalog_database.payflow.name
  table_type    = "EXTERNAL_TABLE"
  parameters    = { "classification" = "parquet" }
  storage_descriptor {
    location      = "s3://${var.output_bucket}/user_daily_agg"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"
    ser_de_info {
      name                  = "parquet"
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }
    columns {
      name = "user_id"
      type = "string"
    }
  }
  partition_keys {
    name = "agg_date"
    type = "string"
  }
}

# 3. merchant_daily_agg
resource "aws_glue_catalog_table" "merchant_daily_agg" {
  name          = "merchant_daily_agg"
  database_name = aws_glue_catalog_database.payflow.name
  table_type    = "EXTERNAL_TABLE"
  parameters    = { "classification" = "parquet" }
  storage_descriptor {
    location      = "s3://${var.output_bucket}/merchant_daily_agg"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"
    ser_de_info {
      name                  = "parquet"
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }
    columns {
      name = "merchant_id"
      type = "string"
    }
  }
  partition_keys {
    name = "agg_date"
    type = "string"
  }
}

# 4. fraud_analytics
resource "aws_glue_catalog_table" "fraud_analytics" {
  name          = "fraud_analytics"
  database_name = aws_glue_catalog_database.payflow.name
  table_type    = "EXTERNAL_TABLE"
  parameters    = { "classification" = "parquet" }
  storage_descriptor {
    location      = "s3://${var.output_bucket}/fraud_analytics"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"
    ser_de_info {
      name                  = "parquet"
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }
    columns {
      name = "txn_id"
      type = "string"
    }
  }
  partition_keys {
    name = "txn_date"
    type = "string"
  }
}

# 5. compliance_aml
resource "aws_glue_catalog_table" "compliance_aml" {
  name          = "compliance_aml"
  database_name = aws_glue_catalog_database.payflow.name
  table_type    = "EXTERNAL_TABLE"
  parameters    = { "classification" = "parquet" }
  storage_descriptor {
    location      = "s3://${var.output_bucket}/compliance/aml_suspicious_activity"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"
    ser_de_info {
      name                  = "parquet"
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }
    columns {
      name = "alert_id"
      type = "string"
    }
  }
}

# 6. data_quality_metrics
resource "aws_glue_catalog_table" "data_quality_metrics" {
  name          = "data_quality_metrics"
  database_name = aws_glue_catalog_database.payflow.name
  table_type    = "EXTERNAL_TABLE"
  parameters    = { "classification" = "parquet" }
  storage_descriptor {
    location      = "s3://${var.output_bucket}/compliance/data_quality_metrics"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"
    ser_de_info {
      name                  = "parquet"
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }
    columns {
      name = "check_name"
      type = "string"
    }
  }
}

# Glue Jobs 1 to 6
resource "aws_glue_job" "stage1" {
  name     = "${var.prefix}-payflow-stage1-ingestion"
  role_arn = var.role_arn

  glue_version      = "4.0"
  worker_type       = "G.2X"
  number_of_workers = 2

  command {
    script_location = "s3://${var.staged_bucket}/scripts/glue_stage1.py"
    python_version  = "3"
  }

  default_arguments = {
    "--job-bookmark-option" = "job-bookmark-enable"
  }
}

resource "aws_glue_job" "stage2" {
  name     = "${var.prefix}-payflow-stage2-dimensions"
  role_arn = var.role_arn

  glue_version      = "4.0"
  worker_type       = "G.2X"
  number_of_workers = 2

  command {
    script_location = "s3://${var.staged_bucket}/scripts/glue_stage2.py"
    python_version  = "3"
  }

  default_arguments = {
    "--job-bookmark-option" = "job-bookmark-enable"
  }
}

resource "aws_glue_job" "stage3" {
  name     = "${var.prefix}-payflow-stage3-enrichment"
  role_arn = var.role_arn

  glue_version      = "4.0"
  worker_type       = "G.2X"
  number_of_workers = 2

  command {
    script_location = "s3://${var.staged_bucket}/scripts/glue_stage3.py"
    python_version  = "3"
  }

  default_arguments = {
    "--job-bookmark-option" = "job-bookmark-enable"
  }
}

resource "aws_glue_job" "stage4" {
  name     = "${var.prefix}-payflow-stage4-features"
  role_arn = var.role_arn

  glue_version      = "4.0"
  worker_type       = "G.2X"
  number_of_workers = 4 # Feature engineering is compute intensive

  command {
    script_location = "s3://${var.staged_bucket}/scripts/glue_stage4.py"
    python_version  = "3"
  }

  default_arguments = {
    "--job-bookmark-option" = "job-bookmark-enable"
  }
}

resource "aws_glue_job" "stage5" {
  name     = "${var.prefix}-payflow-stage5-aggregation"
  role_arn = var.role_arn

  glue_version      = "4.0"
  worker_type       = "G.2X"
  number_of_workers = 2

  command {
    script_location = "s3://${var.staged_bucket}/scripts/glue_stage5.py"
    python_version  = "3"
  }

  default_arguments = {
    "--job-bookmark-option" = "job-bookmark-enable"
  }
}

resource "aws_glue_job" "stage6" {
  name     = "${var.prefix}-payflow-stage6-output"
  role_arn = var.role_arn

  glue_version      = "4.0"
  worker_type       = "G.2X"
  number_of_workers = 2

  command {
    script_location = "s3://${var.staged_bucket}/scripts/glue_stage6.py"
    python_version  = "3"
  }

  default_arguments = {
    "--job-bookmark-option" = "job-bookmark-enable"
  }
}
