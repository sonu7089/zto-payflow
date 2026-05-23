# AGENTS.md — Coding Standards & Agent Instructions

> This file defines coding patterns, conventions, and rules that **all contributors and AI agents** must follow when working on this project. Treat every directive here as mandatory unless the README or a phase plan explicitly overrides it.

---

## Project Overview

**PayFlow Financial Transaction Analytics & Fraud Detection Pipeline**

- **Language:** Python 3.10+
- **Framework:** PySpark 3.5.x (runs locally and on AWS Glue 4.0)
- **Testing:** pytest + chispa (DataFrame assertions)
- **Infrastructure:** AWS (S3, Glue, Athena, CloudWatch) via Terraform
- **Data:** 6 source systems → 6 pipeline stages → 6 output datasets

---

## 1. Configuration Over Hardcoding

### 1.1 — Use Config Files for Anything That Can Change

**Never hardcode values that vary between environments, could be tuned, or represent business rules.** Pull them from configuration files instead.

| What | Where | Format |
|------|-------|--------|
| Paths (local vs S3) | `config/environments/local.yaml`, `config/environments/production.yaml` | YAML |
| Feature definitions (window sizes, thresholds) | `config/feature_config.yaml` | YAML |
| AWS resource names, prefixes | `config/aws_config.py` | Python constants |
| Schema definitions | `src/lib/schemas.py` | PySpark `StructType` |
| DQ thresholds (null %, anomaly %) | `config/feature_config.yaml` | YAML |

### 1.2 — Configurable Variables Checklist

These values **must** come from configuration — never inline:

```python
# ❌ WRONG — hardcoded
HIGH_RISK_COUNTRIES = ['RU', 'IR', 'KP', 'SY', 'CU', 'VE', 'MM', 'BY']
AML_THRESHOLD = 10000
WINDOW_1H_SECONDS = 3600
S3_BUCKET = "user2-payflow-pipeline"

# ✅ CORRECT — loaded from config
from config import get_config
cfg = get_config()
HIGH_RISK_COUNTRIES = cfg["compliance"]["high_risk_countries"]
AML_THRESHOLD = cfg["compliance"]["aml_threshold_usd"]
WINDOW_1H_SECONDS = cfg["features"]["velocity"]["window_1h_seconds"]
S3_BUCKET = cfg["aws"]["s3_bucket"]
```

### 1.3 — Configuration Taxonomy

```yaml
# config/feature_config.yaml
features:
  velocity:
    window_1h_seconds: 3600
    window_24h_seconds: 86400
    window_7d_seconds: 604800
    window_30d_seconds: 2592000

  risk_indicators:
    high_risk_mcc_codes: ['6012', '6051', '5999', '7995']
    merchant_risk_mapping:
      low: 1
      medium: 2
      high: 3
      critical: 4
    device_risk_weights:
      is_emulator: 40
      is_rooted: 30
      device_type_unknown: 15
      shared_device: 15

  anomaly_detection:
    exchange_rate_deviation_pct: 0.10
    duplicate_txn_window_seconds: 60
    round_amount_thresholds: [100, 500, 1000, 5000, 10000]

compliance:
  aml_threshold_usd: 10000
  structuring_min_txn_count: 3
  structuring_window_hours: 24
  high_risk_countries: ['RU', 'IR', 'KP', 'SY', 'CU', 'VE', 'MM', 'BY']

data_quality:
  null_threshold_pct: 0.0
  freshness_max_hours: 4
  anomaly_deviation_pct: 0.10

spark:
  shuffle_partitions: 4          # local mode; override in production
  timezone: "UTC"
  adaptive_query_execution: true
  broadcast_threshold_mb: 100
```

### 1.4 — Environment-Specific Paths

```yaml
# config/environments/local.yaml
mode: local
paths:
  raw: ./sample_data
  staged: ./output/staged
  output: ./output
  quarantine: ./output/quarantine

# config/environments/production.yaml
mode: glue
paths:
  raw: s3://user2-payflow-pipeline/raw
  staged: s3://user2-payflow-pipeline/staged
  output: s3://user2-payflow-pipeline/output
  quarantine: s3://user2-payflow-pipeline/quarantine
```

### 1.5 — How to Load Config

Use `src/lib/utils.py` → `get_config(env="local")` to load the merged configuration. Every job and library module receives its config through function parameters — **never import config at module level**.

```python
# ✅ Config passed as parameter
def compute_velocity_features(df: DataFrame, window_config: dict) -> DataFrame:
    window_1h = window_config["window_1h_seconds"]
    ...

# ❌ Config imported at module level
from config.feature_config import WINDOW_1H_SECONDS  # Don't do this
```

---

## 2. Testing Standards

### 2.1 — Test Requirements

| Rule | Details |
|------|---------|
| **Every module gets tests** | No `src/lib/*.py` or `src/jobs/*.py` file without a corresponding test file |
| **Test-first when possible** | Write the test, see it fail, implement, see it pass |
| **Minimum coverage** | ≥ 85% line coverage across `src/lib/` and `src/jobs/` |
| **Test count target** | ≥ 120 tests total across all phases |
| **No regressions** | Adding new code must not break any existing test |

### 2.2 — Test Organization

```
src/tests/
├── conftest.py                  # Shared fixtures (SparkSession, sample data paths)
├── unit/
│   ├── test_schemas.py          # Schema structure validation
│   ├── test_data_quality.py     # DQ engine checks
│   ├── test_ingestion.py        # Ingestion functions
│   ├── test_scd_handler.py      # Point-in-time join logic
│   ├── test_currency_converter.py  # Exchange rate resolution
│   ├── test_enrichment.py       # Dimension joins
│   ├── test_feature_engine.py   # Velocity, behavioral, risk features
│   ├── test_user_daily_agg.py   # User aggregations
│   ├── test_merchant_daily_agg.py  # Merchant aggregations
│   ├── test_compliance.py       # AML, structuring, reconciliation
│   ├── test_dq_metrics.py       # DQ report consolidation
│   ├── test_sql_queries.py      # Athena SQL query validation
│   └── test_terraform.py        # Terraform plan validation
└── integration/
    ├── test_stage1_e2e.py       # Full ingestion pipeline
    ├── test_stage2_e2e.py       # SCD + currency end-to-end
    ├── test_stage3_4_e2e.py     # Enrichment + features end-to-end
    ├── test_stage5_6_e2e.py     # Aggregation + output end-to-end
    └── test_full_pipeline.py    # All 6 stages sequentially
```

### 2.3 — Test Patterns

#### Use Shared Fixtures

```python
# src/tests/conftest.py
@pytest.fixture(scope="session")
def spark():
    """Single SparkSession for the entire test suite — session-scoped for speed."""

@pytest.fixture(scope="session")
def sample_data_path():
    """Path to sample_data/ directory."""

@pytest.fixture
def sample_transactions(spark, sample_data_path):
    """Load sample transactions as a DataFrame."""
```

#### Use chispa for DataFrame Assertions

```python
from chispa.dataframe_comparer import assert_df_equality

def test_pit_join_selects_correct_version(spark, sample_transactions, sample_merchants):
    result = point_in_time_join(sample_transactions, sample_merchants, ...)
    expected = spark.createDataFrame([...], schema=...)
    assert_df_equality(result, expected, ignore_row_order=True)
```

#### Name Tests Descriptively

```python
# ✅ Good — describes input, expected behavior
def test_usd_transaction_rate_is_1():
def test_pit_join_boundary_condition_at_midnight():
def test_refund_negative_amount_preserves_sign():

# ❌ Bad — vague, untraceable
def test_join():
def test_it_works():
def test_1():
```

#### Test Edge Cases Explicitly

Every module must test at minimum:
- **Happy path** — normal input → expected output
- **Null handling** — NULL keys, NULL optional fields
- **Boundary conditions** — SCD2 valid_from/valid_to boundaries, midnight timestamps
- **Empty DataFrames** — zero-row inputs must not crash
- **Idempotency** — running twice produces the same result

### 2.4 — Running Tests

```bash
# Full suite
pytest -v --tb=short

# With coverage
pytest --cov=src/lib --cov=src/jobs --cov-report=term-missing

# Single phase
pytest src/tests/unit/test_ingestion.py -v

# Integration only
pytest src/tests/integration/ -v
```

---

## 3. Data Engineering Conventions

### 3.1 — Schema Enforcement

- **Always define explicit `StructType` schemas** — no `spark.read.json(path)` without schema.
- **Never use schema inference** — it is non-deterministic and will silently break.
- Use `DecimalType(18, 2)` for all monetary values — **never `DoubleType`** (IEEE 754 precision loss).
- Use `DecimalType(10, 6)` for exchange rates — precision matters for financial calculations.
- Store `mcc_code` as `StringType` — leading zeros are significant.
- All timestamps in UTC. Set `spark.sql.session.timeZone=UTC` at session creation.

```python
# ✅ Explicit schema
df = spark.read.schema(TRANSACTION_SCHEMA).json(path)

# ❌ Inferred schema
df = spark.read.json(path)  # Never do this
```

### 3.2 — Null Handling

- **Left joins always** — missing dimensions must never drop fact records.
- NULL enrichment fields are flagged via DQ, not rejected.
- First-time features (`time_since_last_txn`, `amount_vs_avg_30d`) are NULL — semantically correct.
- Use `coalesce()` with sentinel values only for range comparisons, never for output columns.

```python
# ✅ Sentinel for SCD2 join comparison only
dim_df = dim_df.withColumn(
    "valid_to_cmp",
    F.coalesce(F.col("valid_to"), F.lit("9999-12-31").cast("timestamp"))
)
# The actual valid_to column remains NULL in output
```

### 3.3 — Data Quality

- **Quarantine over reject** — bad records go to `output/quarantine/`, never silently dropped.
- Every DQ check produces a `DataQualityResult` with: check name, source table, pass/fail, metric, threshold.
- DQ results are persisted as Parquet in `output/data_quality/`.
- Track these DQ dimensions: completeness, uniqueness, validity, referential integrity, freshness, anomalies.

### 3.4 — Partitioning & Output Format

| Output | Format | Partition Columns | Write Mode |
|--------|--------|-------------------|------------|
| Enriched transactions | Parquet | `txn_date`, `source_country` | Overwrite |
| User daily aggregates | Parquet | `agg_date` | Overwrite |
| Merchant daily aggregates | Parquet | `agg_date` | Overwrite |
| Fraud analytics | Parquet | `txn_date` | Overwrite |
| Compliance reports | Parquet | — | Overwrite |
| Data quality metrics | Parquet | — | Append |
| Quarantine records | Parquet | Category subfolder | Append |

### 3.5 — Spark Best Practices

```python
# Window functions: RANGE for time-based, ROWS for positional
window_1h = (
    Window.partitionBy("user_id")
    .orderBy("txn_ts_seconds")
    .rangeBetween(-3600, 0)  # seconds-based for time semantics
)

# Cache DataFrames reused 3+ times
enriched_df = enriched_df.cache()

# Repartition before window functions to avoid repeated shuffles
df = df.repartition("user_id")

# Coalesce before writing to avoid small files
df.coalesce(4).write.parquet(output_path)

# Use broadcast for small dimensions
from pyspark.sql.functions import broadcast
df = fact_df.join(broadcast(merchant_df), ...)
```

### 3.6 — Pipeline Stage Contract

Each stage must:
1. **Read from** the previous stage's output (or raw data for stage 1)
2. **Be independently re-runnable** — idempotent, no side-effect accumulation
3. **Write to** a well-defined output path in Parquet format
4. **Produce DQ results** for its processing step
5. **Accept config as parameters** — paths, thresholds, etc.

```python
# Every stage follows this signature pattern
def run_stage_N(spark: SparkSession, input_path: str, output_path: str, config: dict) -> None:
    """
    Reads from input_path, processes, writes to output_path.
    Config contains all tunable parameters.
    Idempotent: safe to re-run.
    """
```

---

## 4. Code Style & Structure

### 4.1 — Python Conventions

- **Type hints** on all function signatures
- **Docstrings** on all public functions (Google style)
- **No star imports** — always `from pyspark.sql import functions as F`
- **Constants in UPPER_SNAKE_CASE**, variables in `lower_snake_case`
- Line length: 120 characters max
- Use f-strings for string formatting

### 4.2 — Module Responsibilities

| Module | Responsibility | Does NOT Do |
|--------|---------------|-------------|
| `src/lib/schemas.py` | StructType definitions for all sources | Any data processing |
| `src/lib/data_quality.py` | DQ checks, quarantine logic | Schema definitions |
| `src/lib/scd_handler.py` | Point-in-time joins, SCD2 integrity checks | Currency conversion |
| `src/lib/currency_converter.py` | Exchange rate resolution, USD normalization | Feature computation |
| `src/lib/feature_engine.py` | Velocity, behavioral, risk feature computation | Aggregation |
| `src/lib/utils.py` | SparkSession factory, config loader, path helpers | Business logic |
| `src/jobs/stage*.py` | Orchestration of a single pipeline stage | Reusable logic (that goes in lib/) |

### 4.3 — Import Order

```python
# 1. Standard library
import sys
from datetime import datetime
from typing import List, Optional, Dict

# 2. Third-party
import pytest
import yaml
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import StructType, StructField, StringType, DecimalType

# 3. Project modules
from src.lib.schemas import TRANSACTION_SCHEMA
from src.lib.utils import get_spark_session, get_config
```

### 4.4 — Error Handling

- **Fail loudly on schema violations** — if a source schema changes, the pipeline must break, not silently ingest garbage.
- **Log warnings for soft failures** — orphan foreign keys, missing exchange rates, data outside expected ranges.
- **Never catch generic `Exception`** — catch specific exceptions only.
- Use Python `logging` module, not `print()`.

```python
import logging
logger = logging.getLogger(__name__)

# ✅ Specific exception handling
try:
    df = spark.read.schema(TRANSACTION_SCHEMA).json(path)
except AnalysisException as e:
    logger.error(f"Schema mismatch reading transactions from {path}: {e}")
    raise

# ❌ Generic catch-all
try:
    df = spark.read.json(path)
except Exception:
    pass  # Never do this
```

---

## 5. AWS & Deployment Conventions

### 5.1 — Resource Naming

All AWS resources use the `user2-` prefix (or `user2_` for Glue databases which don't allow hyphens).

```python
# config/aws_config.py
RESOURCE_PREFIX = "user2"

def resource_name(name: str) -> str:
    return f"{RESOURCE_PREFIX}-{name}"

def glue_db_name(name: str) -> str:
    return f"{RESOURCE_PREFIX}_{name}"
```

### 5.2 — Dual-Mode Operation

Code must run identically in local mode and on AWS Glue. Use `get_paths(mode)` to switch:

```python
paths = get_paths(mode="local")   # returns ./sample_data, ./output/...
paths = get_paths(mode="glue")    # returns s3://user2-payflow-pipeline/...
```

### 5.3 — Glue Job Wrappers

Each Glue job wrapper (`glue_stageN.py`) follows this pattern:

```python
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

# Import and run the actual stage logic
from src.jobs.stageN import run_stageN
run_stageN(spark, ...)

job.commit()
```

---

## 6. Git & Workflow

### 6.1 — Commit Messages

Use conventional commits:

```
feat: implement SCD2 point-in-time join handler
fix: handle NULL valid_to in merchant dimension
test: add boundary condition tests for USR-004 midnight transition
docs: add data dictionary for enriched_transactions output
refactor: extract currency fallback logic into separate function
```

### 6.2 — What to Commit

```gitignore
# .gitignore
output/              # Pipeline output — regenerated on each run
__pycache__/
*.pyc
.pytest_cache/
*.egg-info/
.venv/
.terraform/
*.tfstate
*.tfstate.backup
```

### 6.3 — Branch Strategy

- `main` — always passing tests, deployable
- Feature work directly on `main` for this assignment (single developer)
- Tag releases: `v1.0-submission`

---

## 7. Documentation Requirements

### 7.1 — Required Documents

| Document | Purpose |
|----------|---------|
| `ARCHITECTURE.md` | System design, data flow, design decisions |
| `docs/data_dictionary.md` | Every column in every output table |
| `docs/feature_documentation.md` | All 21 fraud features: formula, range, limitations |
| `docs/runbook.md` | How to run locally, deploy to AWS, backfill, troubleshoot |
| `docs/scaling_analysis.md` | Production sizing: cluster, storage, partitioning strategy |
| `analysis/INSIGHTS.md` | Key findings from SQL analytics (Q1-Q12) |

### 7.2 — Inline Documentation

- Every function gets a docstring explaining **what**, **why**, and **edge cases**
- Complex join conditions get a comment block explaining the logic
- Window function specifications get comments with the time semantics

```python
def point_in_time_join(fact_df, dim_df, ...):
    """
    Performs a point-in-time join between a fact table and an SCD2 dimension.
    
    Join condition:
      fact.key = dim.key
      AND dim.valid_from <= fact.timestamp
      AND (dim.valid_to > fact.timestamp OR dim.valid_to IS NULL)
    
    Edge cases:
      - NULL valid_to treated as "current" via coalesce to 9999-12-31
      - valid_from boundary is inclusive, valid_to is exclusive
      - NULL join keys preserved via left join (row kept, dim fields NULL)
    """
```

---

## 8. Quick Reference — Do's and Don'ts

### ✅ DO

- Load all thresholds, country lists, window sizes, and paths from config
- Define explicit PySpark schemas for every data source
- Use `DecimalType` for money and exchange rates
- Write tests before or alongside implementation
- Use `left join` to preserve fact records when dimensions are missing
- Quarantine bad records instead of dropping them
- Make every pipeline stage idempotent and independently re-runnable
- Use `RANGE` windows (not `ROWS`) for time-based computations
- Cache DataFrames that are reused across multiple feature computations
- Log with `logging` module, including stage name and record counts

### ❌ DON'T

- Hardcode paths, thresholds, country lists, or AWS resource names
- Use `DoubleType` for financial amounts
- Use schema inference (`spark.read.json(path)` without `.schema()`)
- Silently drop records that fail quality checks
- Write `except Exception: pass`
- Use `print()` instead of `logging`
- Import configuration at module level — pass it as function parameters
- Skip tests for "simple" functions — every function gets tested
- Use `ROWS BETWEEN` when you need time-based window semantics
- Commit `output/`, `__pycache__/`, or `.terraform/` state files
