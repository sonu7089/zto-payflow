# PayFlow Operations Runbook

This runbook outlines operational procedures for running, deploying, maintaining, and troubleshooting the PayFlow financial transaction processing pipeline.

---

## 1. Local Execution

To execute the pipeline locally, you must have Python 3.10 and PySpark 3.5.x installed.

### Run Stages Sequentially
Run the runner scripts for each stage from the project root:
```bash
# Set PYTHONPATH to the root directory
$env:PYTHONPATH="."

# Run Ingestion
py -3.10 src/jobs/stage1_ingestion.py

# Run Slowly Changing Dimensions & Currency Conversion
py -3.10 src/jobs/stage2_dimensions.py

# Run Transaction Enrichment
py -3.10 src/jobs/stage3_enrichment.py

# Run Feature Engineering
py -3.10 src/jobs/stage4_features.py

# Run Aggregations
py -3.10 src/jobs/stage5_aggregation.py

# Run Output Export
py -3.10 src/jobs/stage6_output.py
```

### Running Test Suite
Execute the pytest suite using Python 3.10:
```bash
py -3.10 -m pytest
```

---

## 2. AWS Production Deployment

### Step 1: Provision Infrastructure with Terraform
1. Set AWS credentials for the profile specified in `user2_credentials.txt` (`[interview]`).
2. Run Terraform commands from the `terraform/` folder:
   ```bash
   cd terraform
   terraform init
   terraform plan
   terraform apply -auto-approve
   ```

### Step 2: Package and Deploy to AWS Glue
To compile the package, upload assets, and provision the Glue database, crawler, and all 6 stages, run the deployment script from the project root:
```bash
py -3.10 scratch/deploy_glue.py
```
This automated script will:
- Bundle `src/` and `config/` into `src.zip`.
- Upload `src.zip` and all Glue wrapper scripts to `s3://user2-payflow-pipeline/scripts/`.
- Provision the Glue Catalog databases (`user2_payflow_db`).
- Create or update the 6 Glue ETL job definitions configured for AWS execution.
- Create or update the Glue Crawler (`user2-output-crawler`) to index the pipeline outputs.

### Step 3: Triggering Pipeline via Step Functions
- Execution is orchestrated by the Step Functions state machine (`user2-payflow-analytics-pipeline`).
- The pipeline can be triggered manually via the AWS Console or programmatically through an EventBridge Scheduler at the configured SLA window (4 AM UTC).

---

## 3. Backfill Procedures

If historical data needs to be backfilled (e.g., for new features or schema adjustments):
1. **Clear S3 partitions:** Delete S3 folders under the destination path for the backfilled days.
2. **Deploy config overrides:** Modify `config/environments/production.yaml` with the target backfill date range.
3. **Execute Job:** Trigger the corresponding stage with Step Functions, specifying the backfill parameter payload:
   ```json
   {
     "start_date": "2024-01-01",
     "end_date": "2024-01-15"
   }
   ```

---

## 4. Troubleshooting & Monitoring

### Common Failures & Resolutions

| Issue | Cause | Action |
|-------|-------|--------|
| **Glue Job SLA Timeout (4h)** | Severe data skew or shuffle block overflow | Increase partition count (`spark.shuffle.partitions`), enable Adaptive Query Execution (AQE), or upscale workers from `G.2X` to `G.4X`. |
| **Data Quality Gate Failure** | Null values on primary keys or schema drifts | Inspect `output/quarantine` Parquet logs. Reach out to upstream teams regarding schema changes. |
| **Exchange Rate Resolution Fails** | Missing currency exchange rate file in landing zone | Verify rate files in S3 raw bucket. The pipeline automatically falls back to last known rate and logs a warning. |

### Monitoring Dashboard
Access the CloudWatch Dashboard named `user2-payflow-analytics-dashboard` to view:
- **Glue Job Status:** Aggregated counts of successful vs failed runs.
- **Execution Durations:** Metrics showing performance trends vs the 4-hour SLA.
- **Data Quality Alerts:** Visual logs of quarantined records.
