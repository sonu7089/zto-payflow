# Phase 1: Project Scaffolding, Data Ingestion & Data Quality Foundation

## Objective
Stand up the full project skeleton, ingest all 6 source datasets with strict schema enforcement, implement the data quality framework, and establish the pytest harness that validates every subsequent phase.

---

## 1.1 — Project Structure & Environment Setup

### Directory Layout
```
ZTO-data-engineer-assignment-FIN/
├── README.md                          # (existing)
├── sample_data/                       # (existing)
├── ARCHITECTURE.md                    # Design decisions document
├── requirements.txt                   # Python dependencies
├── conftest.py                        # Root pytest configuration
├── src/
│   ├── __init__.py
│   ├── jobs/
│   │   ├── __init__.py
│   │   ├── stage1_ingestion.py        # This phase
│   │   ├── stage2_dimensions.py       # Phase 2
│   │   ├── stage3_enrichment.py       # Phase 3
│   │   ├── stage4_features.py         # Phase 4
│   │   ├── stage5_aggregation.py      # Phase 5
│   │   └── stage6_output.py           # Phase 5
│   ├── lib/
│   │   ├── __init__.py
│   │   ├── schemas.py                 # StructType definitions for all sources
│   │   ├── data_quality.py            # Quality checks framework
│   │   ├── scd_handler.py             # Phase 2
│   │   ├── currency_converter.py      # Phase 3
│   │   ├── feature_engine.py          # Phase 4
│   │   └── utils.py                   # Spark session factory, constants
│   └── tests/
│       ├── __init__.py
│       ├── conftest.py                # Shared fixtures (SparkSession, sample data paths)
│       ├── unit/
│       │   ├── __init__.py
│       │   ├── test_schemas.py        # This phase
│       │   ├── test_data_quality.py   # This phase
│       │   ├── test_ingestion.py      # This phase
│       │   └── ...
│       └── integration/
│           ├── __init__.py
│           ├── test_stage1_e2e.py     # This phase
│           └── ...
├── config/
│   ├── schema_definitions/            # Optional YAML mirrors
│   ├── feature_config.yaml
│   └── environments/
│       ├── local.yaml
│       └── production.yaml
├── output/                            # Pipeline output (gitignored)
└── docs/
    └── data_dictionary.md
```

### Dependencies (`requirements.txt`)
```
pyspark==3.5.1
pytest==8.2.0
pytest-cov==5.0.0
chispa==0.10.1          # DataFrame assertion library for Spark
pyyaml==6.0.1
```

### Spark Session Factory (`src/lib/utils.py`)
- Create a `get_spark_session(app_name, config_overrides=None)` function
- Local mode: `local[*]` with `spark.sql.shuffle.partitions=4` (small data)
- Set `spark.sql.session.timeZone=UTC` — critical for timestamp consistency
- Enable adaptive query execution: `spark.sql.adaptive.enabled=true`

---

## 1.2 — Schema Definitions (`src/lib/schemas.py`)

Define explicit `StructType` schemas for every source system. **No schema inference allowed** — this is a production pipeline.

### Schemas to Define

| Source | Key Schema Decisions |
|--------|---------------------|
| **Transactions** | Nested `StructType` for `payment_method`; `MapType(StringType, StringType)` for `metadata`; `amount` as `DecimalType(18,2)` not `DoubleType`; `txn_timestamp` as `TimestampType` |
| **Merchants** | `valid_to` nullable timestamp; `is_current` as `BooleanType`; `mcc_code` as `StringType` (not int — leading zeros possible) |
| **Users** | `risk_score` as `IntegerType`; `valid_to` nullable; JSONL format (one JSON per line) |
| **Device Fingerprints** | `user_ids` as `ArrayType(StringType)` — critical for device sharing detection; `browser` nullable |
| **Fraud Labels** | `fraud_type` nullable; `reviewer_id` nullable; `label_date` as `DateType` |
| **Exchange Rates** | `exchange_rate` as `DecimalType(10,6)` for precision; `rate_hour` as `IntegerType` |

### Design Decisions
- Use `DecimalType` for all monetary values — `DoubleType` introduces floating-point errors in financial data
- Store `mcc_code` as string to preserve any leading zeros
- All timestamps stored in UTC — `spark.sql.session.timeZone=UTC` enforced at session level

---

## 1.3 — Data Ingestion (`src/jobs/stage1_ingestion.py`)

### Ingestion Functions

```python
def ingest_transactions(spark, base_path) -> DataFrame:
    """
    Read daily-partitioned JSON transactions.
    - Reads from partition subdirectories (2024-01-15/, 2024-01-16/)
    - Applies explicit schema (no inference)
    - Adds `txn_date` column extracted from partition path
    - Flattens payment_method struct into top-level columns
    - Handles negative amounts (refunds/chargebacks) correctly
    """

def ingest_merchants(spark, path) -> DataFrame:
    """
    Read CSV merchants with SCD2 versioning.
    - Parse timestamps for valid_from / valid_to
    - Handle empty valid_to as null (current record)
    - Cast boolean fields from string
    """

def ingest_users(spark, path) -> DataFrame:
    """
    Read JSONL users with SCD2 versioning.
    - Handle null valid_to for current records
    - Validate risk_score range (0-1000)
    """

def ingest_devices(spark, path) -> DataFrame:
    """
    Read JSON device fingerprints.
    - Handle array field user_ids
    - Handle sparse/nullable fields (browser, etc.)
    """

def ingest_fraud_labels(spark, path) -> DataFrame:
    """
    Read CSV fraud labels.
    - Handle nullable fraud_type and reviewer_id
    - Parse label_date as DateType
    """

def ingest_exchange_rates(spark, path) -> DataFrame:
    """
    Read CSV exchange rates.
    - Validate rate_hour range (0-23)
    - Use DecimalType for exchange_rate
    """
```

### Edge Cases Identified in Sample Data
1. **Transaction TXN-20240115-010**: `device_id` is `null` (refund via API) — must not fail on null join keys
2. **Transaction TXN-20240115-010**: `amount` is `-50.00` (refund) — pipeline must handle negative amounts
3. **Merchant MER-002 / MER-006**: Two SCD2 versions each — `valid_to` is empty string in CSV, not null
4. **User USR-004**: Two SCD2 versions — `valid_to` transition at `2024-01-14T23:59:59Z` / `2024-01-15T00:00:00Z`
5. **Device DEV-009**: `user_ids` contains `["USR-001", "USR-012"]` — shared device
6. **Exchange rates**: Not all currencies have all hourly rates (sparse matrix) — MXN only at hours 0
7. **Transactions TXN-20240115-009 and TXN-20240115-015**: Same user, same merchant, same amount, 17 seconds apart — potential duplicate

---

## 1.4 — Data Quality Framework (`src/lib/data_quality.py`)

### Quality Check Classes

```python
class DataQualityResult:
    """Holds check name, pass/fail, metric value, and threshold."""

class DataQualityEngine:
    """
    Runs a suite of checks against a DataFrame and returns results.
    
    Checks:
    - null_check(df, columns) → % null per column
    - uniqueness_check(df, key_columns) → duplicate count
    - range_check(df, column, min_val, max_val) → out-of-range count
    - referential_integrity_check(df, ref_df, join_keys) → orphan count
    - freshness_check(df, timestamp_col, max_age_hours) → staleness
    - schema_drift_check(df, expected_schema) → missing/extra columns
    - anomaly_check(df, column, deviation_pct) → anomalous values
    """
```

### Phase 1 Quality Checks to Implement

| Check | Target | Threshold | Action |
|-------|--------|-----------|--------|
| Null txn_id | transactions | 0% | Reject record |
| Null user_id | transactions | 0% | Reject record |
| Invalid currency | transactions | 0% | Quarantine record |
| Duplicate txn_id | transactions | 0% | Flag, keep first |
| Amount = 0 | transactions | Warning | Flag, don't reject |
| risk_score range | users | 0-1000 | Flag out-of-range |
| rate_hour range | exchange_rates | 0-23 | Reject record |
| exchange_rate > 0 | exchange_rates | 100% | Reject record |
| Orphan merchant_id | transactions → merchants | Warning | Flag |
| Orphan user_id | transactions → users | Warning | Flag |
| Potential duplicates | transactions (same user, merchant, amount within 60s) | Flag | Add `is_potential_duplicate` column |

### Output: `output/data_quality/stage1_dq_report/`
- Parquet file with one row per check per run
- Columns: `check_name`, `source_table`, `records_checked`, `records_failed`, `pass_rate`, `threshold`, `status`, `run_timestamp`

---

## 1.5 — Intermediate Output

Write validated, schema-enforced DataFrames to Parquet in `output/staged/`:

```
output/staged/
├── transactions/         # Partitioned by txn_date
├── merchants/            # Single partition (small)
├── users/                # Single partition (small)
├── devices/              # Single partition (small)
├── fraud_labels/         # Single partition (small)
├── exchange_rates/       # Partitioned by rate_date
└── quarantine/           # Records that failed DQ checks
    ├── invalid_currency/
    ├── null_keys/
    └── duplicate_txns/
```

---

## 1.6 — Tests (`src/tests/`)

### Shared Fixtures (`src/tests/conftest.py`)
```python
@pytest.fixture(scope="session")
def spark():
    """Create a SparkSession for the entire test session."""
    
@pytest.fixture(scope="session")
def sample_data_path():
    """Return the path to sample_data/ directory."""

@pytest.fixture
def sample_transactions(spark, sample_data_path):
    """Load sample transactions as a DataFrame."""

@pytest.fixture
def sample_merchants(spark, sample_data_path):
    """Load sample merchants as a DataFrame."""

# ... one fixture per source
```

### Unit Tests (`src/tests/unit/`)

#### `test_schemas.py`
| Test | What It Validates |
|------|-------------------|
| `test_transaction_schema_has_correct_fields` | All expected columns present with correct types |
| `test_transaction_amount_is_decimal` | `amount` is `DecimalType`, not `DoubleType` |
| `test_payment_method_is_struct` | Nested struct parsed correctly |
| `test_metadata_is_map_type` | Metadata parsed as `MapType` |
| `test_merchant_schema_scd2_fields` | `valid_from`, `valid_to`, `is_current` present |
| `test_device_user_ids_is_array` | `user_ids` correctly parsed as `ArrayType` |

#### `test_data_quality.py`
| Test | What It Validates |
|------|-------------------|
| `test_null_check_detects_nulls` | Correctly counts null values |
| `test_null_check_passes_clean_data` | Returns pass for clean data |
| `test_uniqueness_check_finds_duplicates` | Detects duplicate keys |
| `test_range_check_out_of_bounds` | Catches out-of-range values |
| `test_referential_integrity_orphans` | Finds orphan records |
| `test_potential_duplicate_detection` | Flags same user+merchant+amount within 60s |
| `test_invalid_currency_quarantine` | Invalid ISO codes are quarantined |

#### `test_ingestion.py`
| Test | What It Validates |
|------|-------------------|
| `test_ingest_transactions_count` | 30 records across 2 days |
| `test_ingest_transactions_partitioned` | Records from both 2024-01-15 and 2024-01-16 |
| `test_ingest_transactions_null_device_id` | Refund record with null device_id loads correctly |
| `test_ingest_transactions_negative_amount` | Refund/chargeback amounts are negative |
| `test_ingest_merchants_scd2_versions` | MER-002 has 2 versions, 18 total rows |
| `test_ingest_users_scd2_versions` | USR-004 has 2 versions, 17 total rows |
| `test_ingest_devices_shared_device` | DEV-009 has 2 user_ids |
| `test_ingest_exchange_rates_count` | 47 rate records loaded |
| `test_ingest_exchange_rates_precision` | Decimal precision preserved (e.g., 0.0067 not 0.007) |
| `test_ingest_fraud_labels_nullable_fields` | Null fraud_type and reviewer_id handled |

### Integration Tests (`src/tests/integration/`)

#### `test_stage1_e2e.py`
| Test | What It Validates |
|------|-------------------|
| `test_full_ingestion_pipeline` | All 6 sources ingest without error |
| `test_staged_output_written` | Parquet files exist in `output/staged/` |
| `test_quarantine_captures_bad_records` | At least one quarantine category has records |
| `test_dq_report_generated` | DQ report parquet exists with expected columns |
| `test_idempotent_rerun` | Running stage1 twice produces same result |

---

## Success Metrics

| Metric | Target | How to Verify |
|--------|--------|---------------|
| All 6 sources ingest without error | ✅ Zero exceptions | `pytest src/tests/unit/test_ingestion.py` — all pass |
| Schema enforcement: no implicit casts | ✅ Explicit schema match | `test_schemas.py` — all pass |
| DQ engine catches known bad data | ✅ Quarantine count > 0 | `test_data_quality.py` — all pass |
| Potential duplicate detected (TXN-009/015) | ✅ Flagged | Specific test assertion |
| Null device_id on refunds doesn't crash | ✅ Row preserved | `test_ingest_transactions_null_device_id` passes |
| Monetary precision preserved | ✅ DecimalType verified | `test_ingest_exchange_rates_precision` passes |
| Idempotent execution | ✅ Same output on re-run | `test_idempotent_rerun` passes |
| Test coverage for phase 1 code | ≥ 90% | `pytest --cov=src/lib --cov=src/jobs/stage1_ingestion` |
| Total pytest count this phase | ≥ 25 tests | `pytest --co -q \| wc -l` |

---

## Key Design Decisions (for ARCHITECTURE.md)

1. **DecimalType over DoubleType for money** — IEEE 754 floating point loses precision on financial calculations. `DecimalType(18,2)` guarantees cent-level accuracy.
2. **Explicit schemas, never infer** — Schema inference is non-deterministic and fragile. Explicit schemas catch upstream changes immediately.
3. **Quarantine vs. reject** — Invalid records go to a quarantine zone rather than being dropped. This preserves audit trail and allows manual review.
4. **UTC everywhere** — All timestamps stored in UTC. Timezone conversions happen only at presentation layer.
5. **Staged output as Parquet** — Intermediate Parquet enables each stage to be run independently and supports replay/backfill.

---

## Execution Order

```
1. Create project structure and requirements.txt
2. Implement src/lib/utils.py (Spark session factory)
3. Implement src/lib/schemas.py (all 6 schemas)
4. Implement src/tests/conftest.py (shared fixtures)
5. Write test_schemas.py → make tests pass
6. Implement src/lib/data_quality.py (DQ engine)
7. Write test_data_quality.py → make tests pass
8. Implement src/jobs/stage1_ingestion.py (all 6 ingest functions)
9. Write test_ingestion.py → make tests pass
10. Write test_stage1_e2e.py → make tests pass
11. Verify: pytest -v --tb=short → ALL GREEN
```
