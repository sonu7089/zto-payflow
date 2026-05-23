# Phase 7: AWS Glue Pipeline Deployment & Execution

## Objective
Deploy pipeline as AWS Glue jobs, create Glue Data Catalog, run end-to-end, verify all outputs.

---

## 7.1 — Glue Database

```bash
aws glue create-database \
  --database-input '{"Name": "user2_payflow_db"}' \
  --profile interview --region us-west-2
```

## 7.2 — Glue Wrapper Scripts

Each stage gets a `glue_stageN.py` wrapper that initializes GlueContext and calls existing logic:

```python
# Pattern for each glue_stageN.py
import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

args = getResolvedOptions(sys.argv, ['JOB_NAME', 'S3_BUCKET'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Import and run stage logic with S3 paths
from src.jobs.stageN import run_stageN
run_stageN(spark, raw_path=f"s3://{args['S3_BUCKET']}/raw", ...)

job.commit()
```

## 7.3 — Package & Upload

```bash
cd src && zip -r ../src.zip . && cd ..
aws s3 cp src.zip s3://user2-payflow-pipeline/scripts/src.zip --profile interview
# Upload each glue wrapper script
```

## 7.4 — Create Glue Jobs (6 total)

| Job Name | Script | Workers |
|----------|--------|---------|
| `user2-stage1-ingestion` | `glue_stage1.py` | 2×G.1X |
| `user2-stage2-dimensions` | `glue_stage2.py` | 2×G.1X |
| `user2-stage3-enrichment` | `glue_stage3.py` | 2×G.1X |
| `user2-stage4-features` | `glue_stage4.py` | 2×G.1X |
| `user2-stage5-aggregation` | `glue_stage5.py` | 2×G.1X |
| `user2-stage6-output` | `glue_stage6.py` | 2×G.1X |

```bash
aws glue create-job --name "user2-stage1-ingestion" \
  --role "AWSGlueServiceRole" \
  --command '{"Name":"glueetl","ScriptLocation":"s3://user2-payflow-pipeline/scripts/glue_stage1.py","PythonVersion":"3"}' \
  --default-arguments '{"--S3_BUCKET":"user2-payflow-pipeline","--extra-py-files":"s3://user2-payflow-pipeline/scripts/src.zip","--TempDir":"s3://user2-payflow-pipeline/temp/"}' \
  --glue-version "4.0" --number-of-workers 2 --worker-type "G.1X" \
  --profile interview --region us-west-2
# Repeat for stages 2-6
```

## 7.5 — Run Pipeline Sequentially

```bash
aws glue start-job-run --job-name "user2-stage1-ingestion" --profile interview
# Monitor with: aws glue get-job-run --job-name ... --run-id ...
# Run stages 2→6 after each completes
```

## 7.6 — Glue Crawler

```bash
aws glue create-crawler --name "user2-output-crawler" \
  --role "AWSGlueServiceRole" \
  --database-name "user2_payflow_db" \
  --targets '{"S3Targets":[{"Path":"s3://user2-payflow-pipeline/output/"}]}' \
  --profile interview --region us-west-2

aws glue start-crawler --name "user2-output-crawler" --profile interview
```

## 7.7 — Verify

```bash
aws s3 ls s3://user2-payflow-pipeline/output/ --recursive --profile interview
aws glue get-tables --database-name user2_payflow_db --profile interview
```

## 7.8 — Optional: DynamoDB Metadata

```bash
aws dynamodb create-table --table-name user2-pipeline-runs \
  --attribute-definitions AttributeName=run_id,AttributeType=S \
  --key-schema AttributeName=run_id,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST --region us-west-2 --profile interview
```

## Tests

| Test | Validates |
|------|-----------|
| `test_glue_database_exists` | Catalog DB created |
| `test_all_glue_jobs_created` | 6 jobs with user2- prefix |
| `test_stage1_succeeds` | Ingestion job completes |
| `test_all_stages_complete` | All 6 stages succeed |
| `test_s3_output_populated` | Output dirs have Parquet |
| `test_catalog_tables` | Crawler populates tables |

## Execution Order

```
1. Create Glue database
2. Write 6 Glue wrapper scripts
3. Package src/ as zip, upload to S3
4. Create all 6 Glue jobs via CLI
5. Run stages 1→6 sequentially
6. Create and run Crawler
7. Verify catalog tables + S3 outputs
8. Git commit
```
