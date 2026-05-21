# Phase 3: Transaction Enrichment & Feature Engineering

## Objective
Build the enriched transaction dataset by joining all dimensions (from Phase 2), then compute the full suite of fraud detection features: velocity features across multiple time windows, behavioral features, and risk indicators. This is the most compute-intensive phase and where the advanced Spark window functions and self-joins live.

---

## 3.1 — Transaction Enrichment (`src/jobs/stage3_enrichment.py`)

### Pipeline: Build the Fully Enriched Transaction

```python
def enrich_transactions(spark, staged_path, dimensions_path) -> DataFrame:
    """
    Takes staged transactions and joins with all processed dimensions:
    
    1. Load staged transactions (from Phase 1)
    2. Point-in-time join with merchants (Phase 2 SCD handler)
    3. Point-in-time join with users (Phase 2 SCD handler)
    4. Left join with device fingerprints (on device_id)
    5. Apply currency conversion (Phase 2 converter)
    6. Left join with fraud labels (on txn_id)
    7. Add derived columns:
       - txn_date (DATE from txn_timestamp)
       - txn_hour (HOUR from txn_timestamp)
       - cross_border_flag (source_country != dest_country)
       - is_round_amount (amount % 100 == 0 for [100, 500, 1000, 5000, 10000])
    8. Add data quality flags from Phase 1 DQ engine
    
    Output columns (superset):
    - All original txn fields
    - merchant_name, mcc_code, merchant_risk_category, merchant_country, is_verified
    - user_kyc_level, user_risk_score, user_country, account_status
    - device_type, os, is_emulator, is_rooted, device_user_count
    - amount_usd, exchange_rate_used, rate_lookup_type
    - fraud_label, fraud_type, label_source (nullable)
    - cross_border_flag, is_round_amount
    - dq_flags (array of string flags)
    """
```

### Device Risk Score Calculation

```python
def compute_device_risk_score(device_df: DataFrame) -> DataFrame:
    """
    Calculate device_risk_score from device attributes:
    
    Score components (0-100 scale):
    - is_emulator = true    → +40 points
    - is_rooted = true      → +30 points
    - device_type = unknown → +15 points
    - len(user_ids) > 1     → +15 points  (shared device)
    
    Examples from sample data:
    - DEV-003: is_emulator=true                → 40
    - DEV-005: is_rooted=true                  → 30
    - DEV-009: 2 user_ids                      → 15
    - DEV-015: is_emulator=true, is_rooted=true → 70
    - DEV-001: clean                           → 0
    """
```

---

## 3.2 — Feature Engineering (`src/lib/feature_engine.py`)

### 3.2.1 Velocity Features (Window Functions)

These require **self-joins** or **range-based window functions** over the enriched transactions.

```python
def compute_velocity_features(enriched_df: DataFrame) -> DataFrame:
    """
    For each transaction, compute rolling window metrics PER USER:
    
    Features:
    ┌─────────────────────────┬───────────────────────────────────────────┐
    │ Feature                 │ Window Specification                      │
    ├─────────────────────────┼───────────────────────────────────────────┤
    │ txn_count_1h            │ PARTITION BY user_id                      │
    │                         │ ORDER BY txn_timestamp                    │
    │                         │ RANGE BETWEEN 3600 PRECEDING AND CURRENT  │
    ├─────────────────────────┼───────────────────────────────────────────┤
    │ txn_count_24h           │ RANGE BETWEEN 86400 PRECEDING AND CURRENT │
    ├─────────────────────────┼───────────────────────────────────────────┤
    │ txn_count_7d            │ RANGE BETWEEN 604800 PRECEDING AND CURRENT│
    ├─────────────────────────┼───────────────────────────────────────────┤
    │ txn_amount_1h           │ SUM(amount_usd) over 1h window            │
    ├─────────────────────────┼───────────────────────────────────────────┤
    │ txn_amount_24h          │ SUM(amount_usd) over 24h window           │
    ├─────────────────────────┼───────────────────────────────────────────┤
    │ unique_merchants_24h    │ approx_count_distinct or collect_set over  │
    │                         │ 24h window                                │
    ├─────────────────────────┼───────────────────────────────────────────┤
    │ unique_countries_24h    │ collect_set(dest_country) over 24h window  │
    │                         │ → size()                                  │
    ├─────────────────────────┼───────────────────────────────────────────┤
    │ unique_devices_7d       │ collect_set(device_id) over 7d window      │
    │                         │ → size()                                  │
    └─────────────────────────┴───────────────────────────────────────────┘
    
    Implementation:
    - Convert txn_timestamp to unix_timestamp for RANGE windows
    - Use RANGE (not ROWS) for time-based windows
    - For distinct counts: collect_set + size (exact) in sample, 
      approx_count_distinct for production scale
    """
```

#### Spark Window Implementation Detail

```python
# Convert timestamp to seconds for range window
enriched_df = enriched_df.withColumn(
    "txn_ts_seconds", F.unix_timestamp("txn_timestamp")
)

# 1-hour window
window_1h = (
    Window.partitionBy("user_id")
    .orderBy("txn_ts_seconds")
    .rangeBetween(-3600, 0)  # 3600 seconds = 1 hour
)

# 24-hour window  
window_24h = (
    Window.partitionBy("user_id")
    .orderBy("txn_ts_seconds")
    .rangeBetween(-86400, 0)
)

# 7-day window
window_7d = (
    Window.partitionBy("user_id")
    .orderBy("txn_ts_seconds")
    .rangeBetween(-604800, 0)
)
```

### 3.2.2 Behavioral Features

```python
def compute_behavioral_features(enriched_df: DataFrame) -> DataFrame:
    """
    Features that capture user behavior patterns:
    
    ┌──────────────────────┬─────────────────────────────────────────────┐
    │ Feature              │ Logic                                        │
    ├──────────────────────┼─────────────────────────────────────────────┤
    │ is_new_merchant      │ First ever txn with this merchant_id          │
    │                      │ (rank=1 in user+merchant partition)           │
    ├──────────────────────┼─────────────────────────────────────────────┤
    │ is_new_device        │ First ever txn from this device_id            │
    │                      │ (rank=1 in user+device partition)             │
    ├──────────────────────┼─────────────────────────────────────────────┤
    │ is_new_country       │ First ever txn to this dest_country           │
    │                      │ (rank=1 in user+country partition)            │
    ├──────────────────────┼─────────────────────────────────────────────┤
    │ time_since_last_txn  │ Seconds since user's previous transaction     │
    │                      │ lag(txn_timestamp) → datediff in seconds      │
    │                      │ NULL for first transaction                    │
    ├──────────────────────┼─────────────────────────────────────────────┤
    │ amount_vs_avg_30d    │ amount_usd / avg(amount_usd) over 30d window  │
    │                      │ NULL if no prior transactions                 │
    │                      │ Values >3.0 = unusual                        │
    ├──────────────────────┼─────────────────────────────────────────────┤
    │ is_round_amount      │ amount % 100 == 0 for amounts in              │
    │                      │ {100, 500, 1000, 5000, 10000}                │
    └──────────────────────┴─────────────────────────────────────────────┘
    """
```

#### Sample Data Expected Results

| Transaction | is_new_merchant | is_new_device | time_since_last_txn | amount_vs_avg_30d |
|-------------|----------------|---------------|---------------------|-------------------|
| TXN-20240115-001 (USR-001, MER-001) | true | true | NULL (first txn in window) | NULL |
| TXN-20240115-003 (USR-001, MER-002) | true | false (DEV-001 again) | 4887 sec | ~16.7x |
| TXN-20240115-010 (USR-001, MER-001) | false (MER-001 seen before) | true (null device) | 22488 sec | depends on window |
| TXN-20240115-005 (USR-004, MER-004) | true | true | NULL | NULL |
| TXN-20240115-006 (USR-004, MER-006) | true | false (DEV-003) | 315 sec | ~1.03x |

### 3.2.3 Risk Indicators

```python
def compute_risk_indicators(enriched_df: DataFrame) -> DataFrame:
    """
    ┌──────────────────────┬─────────────────────────────────────────────┐
    │ Feature              │ Logic                                        │
    ├──────────────────────┼─────────────────────────────────────────────┤
    │ merchant_risk_score  │ Map: low=1, medium=2, high=3, critical=4     │
    ├──────────────────────┼─────────────────────────────────────────────┤
    │ user_risk_score      │ Directly from user dimension                 │
    ├──────────────────────┼─────────────────────────────────────────────┤
    │ device_risk_score    │ From compute_device_risk_score()             │
    ├──────────────────────┼─────────────────────────────────────────────┤
    │ cross_border_flag    │ source_country != dest_country               │
    ├──────────────────────┼─────────────────────────────────────────────┤
    │ high_risk_mcc        │ mcc_code IN ('6012', '6051', '5999', '7995') │
    │                      │ (money transfer, crypto, misc, gambling)     │
    └──────────────────────┴─────────────────────────────────────────────┘
    
    High-risk MCC codes:
    - 6012: Financial institutions — member purchases (money transfer)
    - 6051: Non-financial institutions — foreign currency/crypto
    - 5999: Miscellaneous and specialty retail
    - 7995: Gambling transactions
    """
```

---

## 3.3 — Feature Orchestration (`src/jobs/stage4_features.py`)

```python
def run_feature_pipeline(spark, enriched_path, output_path):
    """
    Orchestrates all feature computations:
    
    1. Load enriched transactions (from stage3)
    2. Compute velocity features
    3. Compute behavioral features
    4. Compute risk indicators
    5. Union all features into single DataFrame
    6. Write to output/enriched_transactions/ (partitioned by txn_date, source_country)
    
    Optimization:
    - Cache enriched_df before computing features (reused 3 times)
    - Repartition by user_id before window functions
    - Coalesce to avoid small files on output
    """
```

---

## 3.4 — Tests

### Unit Tests

#### `test_enrichment.py`
| Test | What It Validates |
|------|-------------------|
| `test_enriched_txn_has_merchant_fields` | merchant_name, mcc_code, risk_category present |
| `test_enriched_txn_has_user_fields` | user_kyc_level, user_risk_score present |
| `test_enriched_txn_has_device_fields` | device_type, is_emulator, is_rooted present |
| `test_enriched_txn_has_usd_amount` | amount_usd computed for all known currencies |
| `test_enriched_txn_fraud_label_join` | Fraud labels correctly joined |
| `test_cross_border_flag` | US→MX = true, US→US = false |
| `test_device_risk_score_calculation` | DEV-015 (emulator+rooted) = 70 |
| `test_null_device_id_enrichment` | Refund with null device_id → null device fields |

#### `test_feature_engine.py`
| Test | What It Validates |
|------|-------------------|
| `test_txn_count_1h_usr001` | USR-001: TXN-001 (9:23) count=1, TXN-003 (10:45) count=2 |
| `test_txn_count_24h_usr004` | USR-004: TXN-005 and TXN-006 within same hour → count=2 |
| `test_txn_amount_24h_usd` | Sum of USD amounts in 24h window is correct |
| `test_unique_merchants_24h` | USR-001 on Jan 15: MER-001, MER-002 → count=2 |
| `test_unique_countries_24h` | USR-002 on Jan 15: DE only → count=1 |
| `test_unique_devices_7d` | USR-001: DEV-001 on Jan 15, DEV-001+DEV-009 on Jan 16 |
| `test_is_new_merchant` | First appearance per user+merchant correctly flagged |
| `test_is_new_device` | First appearance per user+device correctly flagged |
| `test_is_new_country` | First appearance per user+country correctly flagged |
| `test_time_since_last_txn` | USR-004: TXN-006 - TXN-005 = 315 seconds |
| `test_time_since_last_txn_first` | First transaction → NULL |
| `test_amount_vs_avg_30d` | Ratio calculation verified against manual calc |
| `test_is_round_amount` | 150→false, 9500→false, 1000→true, 5000→true |
| `test_merchant_risk_score_mapping` | low→1, medium→2, high→3, critical→4 |
| `test_high_risk_mcc_flag` | MCC 6012, 6051, 5999 → true; 5732 → false |
| `test_cross_border_flag_computed` | US→MX=true, GB→GB=false |

### Integration Tests

#### `test_stage3_4_e2e.py`
| Test | What It Validates |
|------|-------------------|
| `test_enriched_output_schema` | All expected columns present in output |
| `test_enriched_output_partitioned` | Partitioned by txn_date and source_country |
| `test_all_transactions_have_features` | 30 transactions → 30 rows with all features |
| `test_no_feature_is_all_null` | Each feature column has at least some non-null values |
| `test_velocity_monotonicity` | txn_count_1h <= txn_count_24h <= txn_count_7d |
| `test_amount_usd_positive_for_payments` | Payments have positive amount_usd |
| `test_fraud_labels_joined` | Known fraud txns have labels attached |
| `test_all_phase1_phase2_tests_pass` | No regressions |

---

## Success Metrics

| Metric | Target | How to Verify |
|--------|--------|---------------|
| All fraud features computed | ✅ 21 features present | Schema assertion on output |
| Velocity features use correct time windows | ✅ Manual verification of 5+ txns | `test_txn_count_*` tests pass |
| Behavioral features logically consistent | ✅ is_new_* correct for known data | Compare against hand-traced results |
| Risk indicators correct | ✅ 100% match expected values | `test_merchant_risk_score_mapping` etc. |
| Velocity monotonicity | ✅ count_1h ≤ count_24h ≤ count_7d | `test_velocity_monotonicity` assertion |
| All 30 transactions fully featured | ✅ Zero null rows | `test_all_transactions_have_features` |
| No regressions from Phase 1-2 | ✅ All prior tests pass | Full test suite execution |
| Test count cumulative | ≥ 70 tests | `pytest --co -q` |

---

## Key Design Decisions

1. **RANGE vs ROWS windows** — RANGE windows give time-based semantics (actual seconds), ROWS gives positional. We need time-based for accurate velocity.
2. **collect_set + size for distinct counts** — Exact for sample data. At production scale (50M txns/day), switch to `approx_count_distinct` or HyperLogLog.
3. **Cache enriched_df** — Computed once, used 3 times (velocity, behavioral, risk). `.cache()` prevents recomputation.
4. **Repartition by user_id before windows** — All velocity/behavioral features partition by user_id. Repartitioning once avoids repeated shuffles.
5. **NULL handling for first-time features** — `time_since_last_txn` and `amount_vs_avg_30d` are NULL for first transactions. This is semantically correct — ML models should handle NULL features.

---

## Execution Order

```
1. Implement src/jobs/stage3_enrichment.py (join all dimensions)
2. Write test_enrichment.py → make tests pass
3. Implement src/lib/feature_engine.py (velocity + behavioral + risk)
4. Write test_feature_engine.py → make tests pass
5. Implement src/jobs/stage4_features.py (orchestration)
6. Write test_stage3_4_e2e.py → make tests pass
7. Verify: pytest -v --tb=short → ALL GREEN (Phase 1 + 2 + 3)
```
