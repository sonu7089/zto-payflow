# Phase 5: SQL Analytics, Terraform Infrastructure, Documentation & Polish

## Objective
Write all 12 Athena SQL queries (Q1-Q12), build Terraform infrastructure (S3, Glue, IAM, monitoring), create orchestration (Step Functions/Airflow DAG), write all documentation (ARCHITECTURE.md, data dictionary, runbook, scaling analysis), and run the final full integration test suite.

---

## 5.1 — Athena SQL Queries (`analysis/queries/`)

All queries assume the enriched_transactions and aggregate tables are registered as Glue catalog tables.

### Transaction Analytics

#### Q1: Daily Transaction Volume Trend (`q01_daily_volume.sql`)
```sql
-- Day-over-day % change using LAG window function
SELECT
    txn_date,
    COUNT(*) AS txn_count,
    SUM(amount_usd) AS total_usd_volume,
    AVG(amount_usd) AS avg_txn_size,
    LAG(COUNT(*)) OVER (ORDER BY txn_date) AS prev_day_count,
    ROUND(
        (COUNT(*) - LAG(COUNT(*)) OVER (ORDER BY txn_date)) * 100.0 
        / NULLIF(LAG(COUNT(*)) OVER (ORDER BY txn_date), 0), 2
    ) AS dod_pct_change
FROM enriched_transactions
WHERE txn_type = 'payment'  -- exclude refunds/chargebacks for volume
GROUP BY txn_date
ORDER BY txn_date;
```

#### Q2: Payment Method × Channel Pivot (`q02_payment_channel_pivot.sql`)
```sql
-- Conditional aggregation pivot
SELECT
    payment_method_type,
    COUNT(CASE WHEN channel = 'mobile_app' THEN 1 END) AS mobile_app_count,
    SUM(CASE WHEN channel = 'mobile_app' THEN amount_usd END) AS mobile_app_volume,
    COUNT(CASE WHEN channel = 'web' THEN 1 END) AS web_count,
    SUM(CASE WHEN channel = 'web' THEN amount_usd END) AS web_volume,
    COUNT(CASE WHEN channel = 'api' THEN 1 END) AS api_count,
    SUM(CASE WHEN channel = 'api' THEN amount_usd END) AS api_volume,
    COUNT(CASE WHEN channel = 'pos' THEN 1 END) AS pos_count,
    SUM(CASE WHEN channel = 'pos' THEN amount_usd END) AS pos_volume
FROM enriched_transactions
GROUP BY payment_method_type
ORDER BY COUNT(*) DESC;
```

#### Q3: Geographic Flow Analysis (`q03_geographic_flow.sql`)
```sql
-- Top 10 country corridors by USD volume
SELECT
    source_country,
    dest_country,
    COUNT(*) AS txn_count,
    SUM(amount_usd) AS total_usd_amount,
    AVG(amount_usd) AS avg_usd_amount
FROM enriched_transactions
WHERE txn_type = 'payment'
GROUP BY source_country, dest_country
ORDER BY total_usd_amount DESC
LIMIT 10;
```

#### Q4: Hourly Transaction Pattern (`q04_hourly_pattern.sql`)
```sql
-- Hourly distribution with % of daily total
WITH hourly AS (
    SELECT
        txn_date,
        HOUR(txn_timestamp) AS txn_hour,
        COUNT(*) AS hourly_count,
        SUM(amount_usd) AS hourly_volume
    FROM enriched_transactions
    GROUP BY txn_date, HOUR(txn_timestamp)
),
daily AS (
    SELECT txn_date, SUM(hourly_count) AS daily_total
    FROM hourly
    GROUP BY txn_date
)
SELECT
    h.txn_hour,
    SUM(h.hourly_count) AS total_count,
    SUM(h.hourly_volume) AS total_volume,
    ROUND(SUM(h.hourly_count) * 100.0 / SUM(d.daily_total), 2) AS pct_of_daily
FROM hourly h
JOIN daily d ON h.txn_date = d.txn_date
GROUP BY h.txn_hour
ORDER BY h.txn_hour;
```

### User Behavior Analytics

#### Q5: User Segmentation (`q05_user_segmentation.sql`)
```sql
WITH user_txns AS (
    SELECT user_id, COUNT(*) AS txn_count, SUM(amount_usd) AS total_usd
    FROM enriched_transactions
    GROUP BY user_id
)
SELECT
    CASE
        WHEN txn_count > 100 THEN 'Power'
        WHEN txn_count BETWEEN 10 AND 100 THEN 'Regular'
        WHEN txn_count BETWEEN 2 AND 9 THEN 'Occasional'
        ELSE 'One-time'
    END AS segment,
    COUNT(*) AS user_count,
    SUM(total_usd) AS segment_volume,
    AVG(total_usd / txn_count) AS avg_txn_size
FROM user_txns
GROUP BY
    CASE
        WHEN txn_count > 100 THEN 'Power'
        WHEN txn_count BETWEEN 10 AND 100 THEN 'Regular'
        WHEN txn_count BETWEEN 2 AND 9 THEN 'Occasional'
        ELSE 'One-time'
    END
ORDER BY segment_volume DESC;
```

#### Q6: User Velocity Analysis (`q06_velocity_analysis.sql`)
```sql
-- Users with >20 transactions in any single hour
WITH hourly_velocity AS (
    SELECT
        user_id,
        txn_date,
        HOUR(txn_timestamp) AS txn_hour,
        COUNT(*) AS hourly_count
    FROM enriched_transactions
    GROUP BY user_id, txn_date, HOUR(txn_timestamp)
)
SELECT
    hv.user_id,
    MAX(hv.hourly_count) AS max_hourly_count,
    SUM(hv.hourly_count) AS total_daily_txns,
    MAX(CASE WHEN fl.label = 'fraud' THEN true ELSE false END) AS has_fraud_flag
FROM hourly_velocity hv
LEFT JOIN fraud_labels fl ON hv.user_id = (
    SELECT user_id FROM enriched_transactions WHERE txn_id = fl.txn_id
)
WHERE hv.hourly_count > 20
GROUP BY hv.user_id;
-- Note: With sample data (30 txns), no user exceeds 20/hour.
-- Query designed for production scale.
```

#### Q7: Cross-Border Analysis (`q07_cross_border.sql`)
```sql
SELECT
    CASE WHEN source_country = dest_country THEN 'Domestic' ELSE 'Cross-Border' END AS txn_type_geo,
    COUNT(*) AS txn_count,
    SUM(amount_usd) AS total_volume,
    AVG(amount_usd) AS avg_amount,
    ROUND(SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS success_rate_pct,
    ROUND(
        SUM(CASE WHEN fraud_label = 'fraud' THEN 1 ELSE 0 END) * 100.0 
        / NULLIF(SUM(CASE WHEN fraud_label IS NOT NULL THEN 1 ELSE 0 END), 0), 2
    ) AS fraud_rate_pct
FROM enriched_transactions
GROUP BY CASE WHEN source_country = dest_country THEN 'Domestic' ELSE 'Cross-Border' END;
```

### Fraud & Risk Analytics

#### Q8: Fraud Rate by MCC (`q08_fraud_by_mcc.sql`)
```sql
SELECT
    mcc_code,
    merchant_name,
    COUNT(*) AS total_txns,
    SUM(CASE WHEN fraud_label = 'fraud' THEN 1 ELSE 0 END) AS fraud_count,
    ROUND(
        SUM(CASE WHEN fraud_label = 'fraud' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 4
    ) AS fraud_rate_pct
FROM enriched_transactions
WHERE fraud_label IS NOT NULL
GROUP BY mcc_code, merchant_name
HAVING COUNT(*) > 10  -- Only MCCs with >10 labeled txns
ORDER BY fraud_rate_pct DESC;
```

#### Q9: Device Risk Analysis (`q09_device_risk.sql`)
```sql
SELECT
    device_type,
    is_emulator,
    is_rooted,
    COUNT(*) AS total_txns,
    SUM(CASE WHEN fraud_label = 'fraud' THEN 1 ELSE 0 END) AS fraud_count,
    ROUND(
        SUM(CASE WHEN fraud_label = 'fraud' THEN 1 ELSE 0 END) * 100.0 
        / NULLIF(SUM(CASE WHEN fraud_label IS NOT NULL THEN 1 ELSE 0 END), 0), 2
    ) AS fraud_rate_pct,
    AVG(device_risk_score) AS avg_device_risk
FROM enriched_transactions
GROUP BY device_type, is_emulator, is_rooted
ORDER BY fraud_rate_pct DESC NULLS LAST;
```

#### Q10: Feature Correlation with Fraud (`q10_feature_correlation.sql`)
```sql
SELECT
    fraud_label,
    AVG(txn_amount_24h) AS avg_txn_amount_24h,
    AVG(txn_count_24h) AS avg_txn_count_24h,
    AVG(unique_merchants_24h) AS avg_unique_merchants_24h,
    AVG(CAST(is_new_device AS INT)) AS pct_new_device,
    AVG(CAST(is_new_merchant AS INT)) AS pct_new_merchant,
    AVG(CAST(cross_border_flag AS INT)) AS pct_cross_border,
    AVG(amount_vs_avg_30d) AS avg_amount_ratio,
    AVG(device_risk_score) AS avg_device_risk,
    AVG(user_risk_score) AS avg_user_risk
FROM enriched_transactions
WHERE fraud_label IS NOT NULL
GROUP BY fraud_label;
-- Compare fraud vs not_fraud rows side-by-side.
-- Features with largest delta = highest predictive signal.
```

### Compliance Analytics

#### Q11: Structuring Detection (`q11_structuring.sql`)
```sql
WITH txn_windows AS (
    SELECT
        user_id,
        txn_id,
        amount_usd,
        txn_timestamp,
        SUM(amount_usd) OVER (
            PARTITION BY user_id
            ORDER BY txn_timestamp
            RANGE BETWEEN INTERVAL '24' HOUR PRECEDING AND CURRENT ROW
        ) AS rolling_24h_total,
        COUNT(*) OVER (
            PARTITION BY user_id
            ORDER BY txn_timestamp
            RANGE BETWEEN INTERVAL '24' HOUR PRECEDING AND CURRENT ROW
        ) AS rolling_24h_count
    FROM enriched_transactions
    WHERE amount_usd > 0  -- exclude refunds/chargebacks
)
SELECT
    user_id,
    MAX(rolling_24h_count) AS max_24h_txn_count,
    MAX(rolling_24h_total) AS max_24h_total,
    MIN(txn_timestamp) AS window_start,
    MAX(txn_timestamp) AS window_end
FROM txn_windows
WHERE rolling_24h_count >= 3
  AND rolling_24h_total > 10000
  AND amount_usd < 10000  -- each individual under threshold
GROUP BY user_id
ORDER BY max_24h_total DESC;
```

#### Q12: High-Risk Corridor Monitoring (`q12_high_risk_corridors.sql`)
```sql
WITH high_risk_countries AS (
    SELECT country_code FROM (VALUES ('RU'), ('IR'), ('KP'), ('SY'), ('CU'), ('VE'), ('MM'), ('BY')) AS t(country_code)
),
hr_txns AS (
    SELECT *
    FROM enriched_transactions
    WHERE source_country IN (SELECT country_code FROM high_risk_countries)
       OR dest_country IN (SELECT country_code FROM high_risk_countries)
),
platform_avg AS (
    SELECT
        txn_date,
        AVG(amount_usd) AS platform_avg_amount,
        COUNT(*) AS platform_daily_count
    FROM enriched_transactions
    GROUP BY txn_date
)
SELECT
    hr.txn_date,
    COUNT(*) AS hr_txn_count,
    SUM(hr.amount_usd) AS hr_total_volume,
    AVG(hr.amount_usd) AS hr_avg_amount,
    COUNT(DISTINCT hr.user_id) AS hr_unique_users,
    pa.platform_avg_amount,
    ROUND(AVG(hr.amount_usd) / pa.platform_avg_amount, 2) AS vs_platform_avg
FROM hr_txns hr
JOIN platform_avg pa ON hr.txn_date = pa.txn_date
GROUP BY hr.txn_date, pa.platform_avg_amount
ORDER BY hr.txn_date;
```

### Query Results (`analysis/results/`)
- Run each query against sample data
- Save results as CSV in `analysis/results/q01_daily_volume.csv` etc.
- Write `analysis/INSIGHTS.md` summarizing key findings

---

## 5.2 — Terraform Infrastructure (`terraform/`)

### Module Structure

#### `terraform/main.tf`
```hcl
# Provider config (AWS)
# Module invocations for s3, glue, iam, monitoring
```

#### `terraform/modules/s3/`
```
- Raw data bucket (sample_data landing zone)
- Staged data bucket (intermediate parquet)
- Output data bucket (final outputs)
- Quarantine bucket (failed DQ records)
- Lifecycle rules: 
  - Raw → Glacier after 90 days
  - Quarantine → delete after 365 days
- Bucket versioning enabled for audit trail
- Server-side encryption (SSE-S3)
```

#### `terraform/modules/glue/`
```
- Glue Catalog Database
- Glue Tables for all 6 outputs:
  - enriched_transactions (partitioned by txn_date, source_country)
  - user_daily_agg (partitioned by agg_date)
  - merchant_daily_agg (partitioned by agg_date)
  - fraud_analytics (partitioned by txn_date)
  - compliance_aml
  - data_quality_metrics
- Glue Crawler for schema discovery
- Glue ETL Jobs for each pipeline stage
  - Worker type: G.2X for feature engineering
  - Number of workers: configurable per stage
  - Job bookmarks enabled for incremental processing
```

#### `terraform/modules/iam/`
```
- Glue Job execution role
- S3 read/write policies per bucket
- Glue catalog permissions
- CloudWatch logging permissions
- Least-privilege principle
```

#### `terraform/modules/monitoring/`
```
- CloudWatch Alarms:
  - Job failure alerts
  - Job duration exceeds SLA (4 hours)
  - DQ check failures > threshold
- CloudWatch Dashboards:
  - Pipeline execution status
  - Data quality trend
  - Processing latency
- SNS Topic for notifications
```

---

## 5.3 — Orchestration (`orchestration/`)

### Step Functions State Machine (`orchestration/step_functions/`)

```json
{
  "Comment": "PayFlow Transaction Analytics Pipeline",
  "StartAt": "Stage1_Ingestion",
  "States": {
    "Stage1_Ingestion": { "Next": "Stage1_DQ_Gate" },
    "Stage1_DQ_Gate": {
      "Type": "Choice",
      "Choices": [{ "Variable": "$.dq_pass", "BooleanEquals": true, "Next": "Stage2_Dimensions" }],
      "Default": "Alert_DQ_Failure"
    },
    "Stage2_Dimensions": { "Next": "Stage3_Enrichment" },
    "Stage3_Enrichment": { "Next": "Stage4_Features" },
    "Stage4_Features": { "Next": "Stage5_Aggregation" },
    "Stage5_Aggregation": { "Next": "Stage6_Output" },
    "Stage6_Output": { "Next": "Success" },
    "Alert_DQ_Failure": { "Type": "Task", "End": true },
    "Success": { "Type": "Succeed" }
  }
}
```

### Schedule (`orchestration/schedules.yaml`)
```yaml
pipeline:
  name: payflow-daily-pipeline
  schedule: "cron(0 4 * * ? *)"  # Run at 4 AM UTC daily
  timeout_minutes: 240            # 4 hour SLA
  retry:
    max_attempts: 2
    backoff_seconds: 300
```

---

## 5.4 — Documentation

### `ARCHITECTURE.md`
- System overview diagram (Mermaid)
- Data flow: Source → Ingestion → Staging → Enrichment → Features → Aggregation → Output
- Design decisions (from all phases)
- Performance considerations at scale
- Security and compliance approach

### `docs/data_dictionary.md`
- Every column in every output table
- Data types, nullable, description
- Business rules and edge cases
- Source lineage

### `docs/feature_documentation.md`
- Each of the 21 fraud features
- Calculation methodology
- Expected value ranges
- Known limitations
- Update cadence

### `docs/runbook.md`
- How to run the pipeline locally
- How to deploy to AWS
- How to backfill historical data
- How to handle late-arriving fraud labels
- Troubleshooting common failures
- Monitoring and alerting guide

### `docs/scaling_analysis.md`
```
Production Scale Estimates:
- 50M transactions/day × 1KB avg = 50GB raw data/day
- Enriched: ~3KB/record → 150GB/day
- Features: compute-intensive, ~45 min on 20× G.2X workers
- Storage: ~55TB/year for enriched + aggregates
- Recommended cluster: 20× G.2X Glue workers (320 DPUs)

Optimization Strategy:
- Bucketing by user_id (256 buckets) for velocity calculations
- Partition pruning on txn_date for all queries
- Broadcast join for merchants (~100MB), hash join for users (~20GB)
- Z-ordering on (user_id, txn_timestamp) for range queries
- AQE enabled for runtime plan optimization
```

---

## 5.5 — Tests

### SQL Query Tests (`src/tests/unit/test_sql_queries.py`)
| Test | What It Validates |
|------|-------------------|
| `test_q01_returns_results` | Query executes and returns rows |
| `test_q01_dod_change_calculated` | Day-over-day % change is non-null for day 2 |
| `test_q02_pivot_all_channels` | All 4 channels appear in results |
| `test_q03_top_corridors` | US→US is top domestic corridor |
| `test_q05_segmentation_complete` | All users assigned to a segment |
| `test_q07_cross_border_domestic_split` | Both categories present |
| `test_q10_fraud_vs_nonfraud` | Both labels have results |
| `test_q11_structuring_query_runs` | No syntax errors on sample data |
| `test_q12_high_risk_corridor` | RU transactions detected |

### Terraform Validation (`src/tests/unit/test_terraform.py`)
| Test | What It Validates |
|------|-------------------|
| `test_terraform_validate` | `terraform validate` passes |
| `test_terraform_plan_no_errors` | `terraform plan` completes |
| `test_all_outputs_have_glue_tables` | 6 output tables defined |
| `test_iam_least_privilege` | No `*` resources in policies |

### Final Integration Suite (`src/tests/integration/test_full_pipeline.py`)
| Test | What It Validates |
|------|-------------------|
| `test_end_to_end_pipeline` | Run all stages sequentially → all outputs generated |
| `test_output_enriched_transactions_complete` | 30 records with all features |
| `test_output_user_daily_agg_complete` | Aggregates for all active users |
| `test_output_merchant_daily_agg_complete` | Aggregates for all merchants with txns |
| `test_output_fraud_analytics` | Labeled transactions with features |
| `test_output_compliance_aml` | AML alerts generated |
| `test_output_data_quality_metrics` | DQ report comprehensive |
| `test_output_partitioning` | All outputs correctly partitioned |
| `test_pipeline_idempotent` | Running twice produces identical output |
| `test_pipeline_under_4_hours_sla` | Execution time measured (sample = seconds) |

---

## Success Metrics

| Metric | Target | How to Verify |
|--------|--------|---------------|
| All 12 SQL queries execute | ✅ Zero syntax errors | `test_q*` tests pass |
| SQL results saved to analysis/results/ | ✅ 12 CSV files | File existence check |
| INSIGHTS.md written with findings | ✅ Non-trivial analysis | Manual review |
| Terraform validates | ✅ `terraform validate` passes | `test_terraform_validate` |
| All 4 documentation files written | ✅ Files exist, non-empty | File existence check |
| Full end-to-end pipeline runs | ✅ All 6 outputs generated | `test_end_to_end_pipeline` |
| Pipeline idempotent | ✅ Identical output on re-run | `test_pipeline_idempotent` |
| Total test count | ≥ 120 tests | `pytest --co -q` |
| Test coverage | ≥ 85% across all modules | `pytest --cov` |
| Zero regressions from Phase 1-4 | ✅ All prior tests pass | Full suite |

---

## Key Design Decisions

1. **Athena-compatible SQL** — Queries use Presto/Trino syntax (Athena v3). Avoid MySQL/PostgreSQL-specific syntax.
2. **Results as CSV** — Human-readable for review. Also stored as Parquet for programmatic access.
3. **Terraform modules** — Modular design allows reuse across environments (dev/staging/prod).
4. **Step Functions over Airflow** — Simpler for linear pipeline. DQ gates built as Choice states.
5. **4-hour SLA monitored** — CloudWatch alarm if pipeline exceeds 240 minutes.

---

## Execution Order

```
1. Write all 12 SQL queries (q01-q12)
2. Run queries against sample data, save results
3. Write analysis/INSIGHTS.md
4. Write test_sql_queries.py → make tests pass
5. Create Terraform modules (s3, glue, iam, monitoring)
6. Write test_terraform.py → make tests pass
7. Create orchestration (Step Functions state machine)
8. Write ARCHITECTURE.md
9. Write docs/data_dictionary.md
10. Write docs/feature_documentation.md
11. Write docs/runbook.md
12. Write docs/scaling_analysis.md
13. Write test_full_pipeline.py → make tests pass
14. Final: pytest -v --tb=short → ALL GREEN (100% phases)
15. Review: pytest --cov → coverage report
```

---

## Final Deliverable Checklist

```
✅ src/jobs/stage1_ingestion.py
✅ src/jobs/stage2_dimensions.py
✅ src/jobs/stage3_enrichment.py
✅ src/jobs/stage4_features.py
✅ src/jobs/stage5_aggregation.py
✅ src/jobs/stage6_output.py
✅ src/lib/schemas.py
✅ src/lib/data_quality.py
✅ src/lib/scd_handler.py
✅ src/lib/currency_converter.py
✅ src/lib/feature_engine.py
✅ src/lib/utils.py
✅ src/tests/ (120+ tests, all green)
✅ analysis/queries/ (q01-q12)
✅ analysis/results/ (12 CSV files)
✅ analysis/INSIGHTS.md
✅ terraform/ (main.tf + 4 modules)
✅ orchestration/ (Step Functions + schedules)
✅ config/ (feature_config.yaml, environments)
✅ ARCHITECTURE.md
✅ docs/ (4 documentation files)
✅ output/ (6 output directories, partitioned)
```
