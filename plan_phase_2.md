# Phase 2: SCD Type 2 Handling & Exchange Rate Lookups

## Objective
Implement the temporal join logic that is the **backbone** of this entire pipeline: correctly resolving SCD Type 2 dimension records at transaction time, and performing range-based exchange rate lookups with hourly granularity and daily fallback.

---

## 2.1 — SCD Type 2 Handler (`src/lib/scd_handler.py`)

### Core Logic: Point-in-Time Join

The fundamental requirement: **a transaction at time T must use the dimension record whose `valid_from <= T < valid_to` (or `valid_to IS NULL` for current records).**

```python
def point_in_time_join(
    fact_df: DataFrame,
    dim_df: DataFrame,
    fact_time_col: str,           # e.g., "txn_timestamp"
    dim_key_col: str,             # e.g., "merchant_id"
    fact_key_col: str,            # e.g., "merchant_id"
    dim_valid_from_col: str,      # "valid_from"
    dim_valid_to_col: str,        # "valid_to"
    select_dim_cols: List[str],   # Which dim columns to bring over
    prefix: str = ""              # Prefix for dim columns to avoid collision
) -> DataFrame:
    """
    Performs a point-in-time join between a fact table and an SCD2 dimension.
    
    Join condition:
      fact.key = dim.key
      AND dim.valid_from <= fact.timestamp
      AND (dim.valid_to > fact.timestamp OR dim.valid_to IS NULL)
    
    Handles:
    - NULL valid_to (current record) via coalesce to far-future sentinel
    - Transactions exactly at valid_from boundary (inclusive)
    - Transactions exactly at valid_to boundary (exclusive — belongs to next version)
    - No matching dimension record → left join preserves transaction with NULL dim fields
    """
```

### Sample Data Proof Points

| Transaction | Timestamp | Dimension | Expected Version |
|-------------|-----------|-----------|-----------------|
| TXN-20240115-003 | 2024-01-15T10:45:12Z | MER-002 | `risk_category=high` (valid_from=2024-01-01) |
| TXN-20240116-009 | 2024-01-16T15:00:00Z | MER-002 | `risk_category=high` (valid_from=2024-01-01) |
| TXN-20240115-005 | 2024-01-15T12:00:15Z | USR-004 | `kyc_level=enhanced, risk_score=650` (valid_from=2024-01-15) |
| TXN-20240115-006 | 2024-01-15T12:05:30Z | MER-006 | `risk_category=medium` (valid_to=2024-01-10) → Actually `critical` since valid_from=2024-01-11 |

> **Critical edge case**: USR-004 transitions at exactly `2024-01-15T00:00:00Z`. Transactions on 2024-01-15 should use the NEW version (enhanced/650), not the old (basic/450).

### Optimization: Broadcast Join for Dimensions

```python
def optimized_scd_join(fact_df, dim_df, ...):
    """
    For production scale:
    - Merchants (~500K records × ~3 versions avg = 1.5M) → broadcastable
    - Users (~100M records × ~2 versions avg = 200M) → NOT broadcastable
    
    Strategy:
    - Broadcast merchants dimension (< 100MB threshold)
    - For users: bucket by user_id + range partition on valid_from
    - Use broadcast hint: F.broadcast(dim_df) when small enough
    """
```

---

## 2.2 — Exchange Rate Lookup (`src/lib/currency_converter.py`)

### Core Logic: Temporal Rate Resolution

```python
def resolve_exchange_rate(
    txn_df: DataFrame,
    rates_df: DataFrame,
    txn_timestamp_col: str,
    txn_currency_col: str
) -> DataFrame:
    """
    For each transaction, find the exchange rate:
    
    1. PRIMARY: Hourly rate where rate_date = txn_date AND rate_hour <= txn_hour
       → Use the LATEST rate_hour that is <= transaction hour (floor lookup)
    2. FALLBACK: If no hourly match, use rate_hour=0 for that date (daily rate)
    3. LAST RESORT: If no rate for that date, use previous day's latest rate
    4. USD transactions: rate = 1.0 (no conversion needed)
    
    Returns DataFrame with added columns:
    - exchange_rate_used: the rate applied
    - amount_usd: amount * exchange_rate_used
    - rate_lookup_type: 'hourly' | 'daily_fallback' | 'previous_day' | 'native_usd'
    """
```

### Rate Resolution Example (from sample data)

| Transaction | Currency | Timestamp | Hour | Available Rates | Selected Rate | Type |
|-------------|----------|-----------|------|----------------|---------------|------|
| TXN-20240115-002 | EUR | 10:15:30 | 10 | 0h=1.0875, 6h=1.0882 | 1.0882 (hour 6) | hourly |
| TXN-20240115-008 | EUR | 15:45:00 | 15 | 0h, 6h, 12h=1.0890 | 1.0890 (hour 12) | hourly |
| TXN-20240115-001 | USD | 09:23:45 | — | — | 1.0 | native_usd |
| TXN-20240115-007 | CAD | 14:22:18 | 14 | 0h=0.7445, 6h=0.7450, 12h=0.7460 | 0.7460 (hour 12) | hourly |

### Edge Case: Missing Currency-Hour Combinations
- MXN only has rates at hour 0 on both days
- Some currencies missing at certain hours (INR missing at hour 6 on 2024-01-15)
- SGD missing at some hours — fallback to previous available

### Currency Converter UDF

```python
@udf(DecimalType(18, 2))
def normalize_to_usd(amount, exchange_rate, is_native_usd):
    """
    Custom UDF for currency normalization.
    - Handles NULL exchange rates gracefully
    - Preserves sign for refunds/chargebacks
    - Returns NULL if no rate available (flagged for DQ)
    """
```

### Anomalous Rate Detection

```python
def detect_anomalous_rates(rates_df: DataFrame) -> DataFrame:
    """
    Flag exchange rates with >10% deviation from previous day's rate
    for the same currency and hour.
    
    Uses window function:
      Window.partitionBy("from_currency").orderBy("rate_date", "rate_hour")
      lag("exchange_rate", 1) to get previous rate
      abs(current - previous) / previous > 0.10 → anomalous
    """
```

---

## 2.3 — Dimension Processing (`src/jobs/stage2_dimensions.py`)

### Pipeline Steps

```python
def process_dimensions(spark, staged_path, output_path):
    """
    1. Load staged merchants, users, devices, exchange_rates
    2. Validate SCD2 integrity:
       - No overlapping valid_from/valid_to for same entity
       - Exactly one is_current=true per entity
       - valid_from < valid_to (when valid_to not null)
    3. Detect anomalous exchange rates
    4. Write processed dimensions to output/dimensions/
    """
```

### SCD2 Integrity Checks

| Check | Logic | Expected Result |
|-------|-------|-----------------|
| No overlapping versions | For each entity, no two records overlap in time | MER-002: v1 ends 2023-12-31, v2 starts 2024-01-01 ✓ |
| Exactly one current | `count(is_current=true)` per entity = 1 | All entities pass |
| Monotonic valid_from | Each subsequent version has later valid_from | All entities pass |
| valid_from < valid_to | When valid_to is not null | All SCD2 records pass |

---

## 2.4 — Tests

### Unit Tests (`src/tests/unit/`)

#### `test_scd_handler.py`
| Test | What It Validates |
|------|-------------------|
| `test_pit_join_selects_correct_version` | MER-002 resolves to correct version for Jan 15 transactions |
| `test_pit_join_boundary_condition` | USR-004 at exactly 2024-01-15T00:00:00Z uses new version |
| `test_pit_join_current_record` | Merchants with `valid_to=null` match correctly |
| `test_pit_join_no_match_preserved` | Transaction with unknown merchant_id → left join preserves row |
| `test_pit_join_null_join_key` | Transaction with null merchant_id → row preserved, dim cols null |
| `test_scd2_integrity_no_overlaps` | Overlapping versions detected and flagged |
| `test_scd2_integrity_single_current` | Exactly one current per entity validated |
| `test_pit_join_with_broadcast` | Broadcast hint doesn't change results |

#### `test_currency_converter.py`
| Test | What It Validates |
|------|-------------------|
| `test_usd_transaction_rate_is_1` | USD → USD = 1.0 |
| `test_hourly_rate_floor_lookup` | EUR at hour 10 picks hour 6 rate |
| `test_hourly_rate_exact_match` | EUR at hour 12 picks hour 12 rate |
| `test_daily_fallback` | Currency with no hourly match uses hour 0 |
| `test_previous_day_fallback` | Missing date uses prior day's rate |
| `test_negative_amount_preserves_sign` | Refund of -50 EUR → negative USD |
| `test_null_rate_returns_null` | Unknown currency → null amount_usd |
| `test_amount_precision` | 89.99 EUR × 1.0882 = 97.9281... rounded to 97.93 |
| `test_anomalous_rate_detection` | >10% deviation flagged |
| `test_rate_lookup_type_column` | Correct classification of lookup method |

### Integration Tests

#### `test_stage2_e2e.py`
| Test | What It Validates |
|------|-------------------|
| `test_merchant_pit_join_all_transactions` | All 30 txns get correct merchant version |
| `test_user_pit_join_all_transactions` | All 30 txns get correct user version (USR-004 key test) |
| `test_currency_conversion_all_transactions` | All 30 txns get USD amounts (or flagged) |
| `test_usd_amounts_non_null_for_known_currencies` | Only unknown currencies have null USD |
| `test_dimension_output_written` | `output/dimensions/` populated |

---

## Success Metrics

| Metric | Target | How to Verify |
|--------|--------|---------------|
| SCD2 point-in-time join correctness | ✅ 100% correct version selection | `test_pit_join_selects_correct_version` — verify against hand-calculated expected values |
| Boundary condition (USR-004 midnight) | ✅ Correct version at boundary | `test_pit_join_boundary_condition` passes |
| Exchange rate resolution accuracy | ✅ All known currencies converted | `test_currency_conversion_all_transactions` — manual verification of 3+ rates |
| Fallback chain works | ✅ hourly → daily → previous_day | `test_daily_fallback`, `test_previous_day_fallback` pass |
| Financial precision maintained | ✅ No floating-point drift | `test_amount_precision` — exact DecimalType comparison |
| Anomalous rate detection works | ✅ Detection fires on synthetic spike | `test_anomalous_rate_detection` passes |
| All Phase 1 tests still pass | ✅ No regression | `pytest src/tests/ -v` — all green |
| Test count cumulative | ≥ 45 tests | Including Phase 1 tests |

---

## Key Design Decisions

1. **valid_to is exclusive** — `valid_from <= txn_time < valid_to`. This avoids double-counting at boundaries and aligns with standard SCD2 convention.
2. **Far-future sentinel for NULL valid_to** — `coalesce(valid_to, '9999-12-31')` simplifies range comparisons while preserving semantics.
3. **Floor-based rate lookup** — Use the latest available rate that doesn't exceed transaction time. Never use a future rate.
4. **Three-tier fallback** — hourly → daily (hour 0) → previous day. Each tier logged in `rate_lookup_type` for audit.
5. **Left joins always** — Missing dimensions should never drop transactions. Null enrichment fields are flagged, not fatal.

---

## Execution Order

```
1. Implement src/lib/scd_handler.py (point_in_time_join + integrity checks)
2. Write test_scd_handler.py → make tests pass
3. Implement src/lib/currency_converter.py (rate resolution + UDF + anomaly detection)
4. Write test_currency_converter.py → make tests pass
5. Implement src/jobs/stage2_dimensions.py (orchestration)
6. Write test_stage2_e2e.py → make tests pass
7. Verify: pytest -v --tb=short → ALL GREEN (Phase 1 + 2)
```
