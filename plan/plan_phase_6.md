# Phase 6: AWS Account Setup & S3 Data Landing

## Objective
Configure AWS CLI, create S3 bucket, upload data/scripts, establish dual-mode config.

---

## 6.1 — AWS CLI Configuration

```bash
aws configure --profile interview
# Key: <PLACEHOLDER_AWS_ACCESS_KEY_ID> / Secret: (from credentials) / Region: us-west-2
aws sts get-caller-identity --profile interview
```

## 6.2 — S3 Bucket

```bash
aws s3 mb s3://user2-payflow-pipeline --region us-west-2 --profile interview
# Create zones: raw/, staged/, output/, quarantine/, scripts/, temp/
```

## 6.3 — Upload Data

```bash
aws s3 sync ./sample_data/ s3://user2-payflow-pipeline/raw/ --profile interview
aws s3 sync ./src/ s3://user2-payflow-pipeline/scripts/src/ --profile interview
```

## 6.4 — AWS Config Module (`config/aws_config.py`)

Centralized naming with `user2-` prefix for all resources. Glue DB uses `user2_` underscore.

Key constants: `S3_BUCKET`, `S3_RAW_PATH`, `S3_STAGED_PATH`, `S3_OUTPUT_PATH`, `GLUE_DATABASE`, `GLUE_JOBS`.

Helper functions: `resource_name(name)` → `user2-{name}`, `glue_db_name(name)` → `user2_{name}`.

## 6.5 — Dual-Mode Utils

Update `src/lib/utils.py` with `get_paths(mode)` returning local or S3 paths.

## 6.6 — Tests

| Test | Validates |
|------|-----------|
| `test_resource_name_prefix` | Prefix applied correctly |
| `test_s3_bucket_exists` | Bucket accessible |
| `test_raw_data_uploaded` | All 6 sources in S3 |
| `test_get_paths_local` | Returns `./` paths |
| `test_get_paths_glue` | Returns `s3://` paths |

## Execution Order

```
1. Configure AWS CLI → verify access
2. Create S3 bucket + folder structure
3. Upload sample_data → S3 raw/
4. Create config/aws_config.py
5. Update utils.py for dual-mode
6. Write + pass tests
7. Upload scripts to S3
8. Git commit
```
