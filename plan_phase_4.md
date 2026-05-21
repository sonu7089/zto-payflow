# Phase 4: Aggregations, Compliance Reports & Output Generation

## Objective
Build all required output datasets: user/merchant daily aggregates (with CUBE/ROLLUP), fraud analytics dataset, AML compliance reports (structuring detection, high-risk corridor monitoring), daily reconciliation, and the final data quality metrics report.

---

## 4.1 — User Daily Aggregates (`src/jobs/stage5_aggregation.py` — Part 1)

### Output: `output/user_daily_agg/` (Partitioned by `agg_date`)

```python
def compute_user_daily_aggregates(enriched_df: DataFrame) -> DataFrame:
    """
    Per user per day:
    
    Base Metrics:
    - total_txn_count
    - total_amount_usd
    - avg_amount_usd
    
    By Transaction Type (PIVOT or conditional aggregation):
    - payment_count, payment_amount_usd
    - refund_count, refund_amount_usd
    - chargeback_count, chargeback_amount_usd
    - transfer_count, transfer_amount_usd
    
    By Channel (conditional aggregation):
    - mobile_app_count, mobile_app_amount_usd
    - web_count, web_amount_usd
    - api_count, api_amount_usd
    - pos_count, pos_amount_usd
    
    Unique Counts:
    - unique_merchants (count distinct merchant_id)
    - unique_devices (count distinct device_id)
    - unique_countries (count distinct dest_country)
    
    Rates:
    - success_rate = completed_count / total_count
    - failure_rate = failed_count / total_count
    
    Fraud (when labels available):
    - labeled_txn_count
    - fraud_count (label = 'fraud')
    - fraud_rate = fraud_count / labeled_txn_count (NULL if no labels)
    
    Implementation: Use conditional aggregations (CASE WHEN + SUM/COUNT)
    for type/channel breakdowns rather than multiple GROUP BY passes.
    """
```

### Sample Data Expected (USR-001, 2024-01-15):
| Metric | Value |
|--------|-------|
| total_txn_count | 3 (TXN-001, 003, 010) |
| total_amount_usd | 150 + 2500 + (-50) = 2600 |
| payment_count | 2 |
| refund_count | 1 |
| unique_merchants | 2 (MER-001, MER-002) |
| success_rate | 1.0 (all completed) |
| fraud_rate | 0.0 (TXN-001 = not_fraud, TXN-003 = not_fraud) |

---

## 4.2 — Merchant Daily Aggregates (`src/jobs/stage5_aggregation.py` — Part 2)

### Output: `output/merchant_daily_agg/` (Partitioned by `agg_date`)

```python
def compute_merchant_daily_aggregates(enriched_df: DataFrame) -> DataFrame:
    """
    Per merchant per day:
    
    Volume:
    - total_txn_count
    - total_amount_usd
    - avg_txn_size_usd
    - median_txn_size_usd (percentile_approx)
    
    Users:
    - unique_users
    
    Risk Metrics:
    - chargeback_count
    - chargeback_rate = chargeback_count / total_txn_count
    - refund_count
    - refund_rate = refund_count / total_txn_count
    
    Geography (using COLLECT_SET + explode or conditional agg):
    - unique_source_countries
    - top_source_country (mode)
    
    Multi-level rollups using CUBE:
    - GroupBy(merchant_id, txn_date) — per merchant per day
    - ROLLUP adds subtotals per merchant (all days) and grand total
    """
```

### CUBE/ROLLUP Demonstration

```python
# Multi-level rollup with CUBE
merchant_agg = (
    enriched_df
    .cube("merchant_id", "txn_date")
    .agg(
        F.count("txn_id").alias("total_txn_count"),
        F.sum("amount_usd").alias("total_amount_usd"),
        F.avg("amount_usd").alias("avg_txn_size_usd"),
        F.percentile_approx("amount_usd", 0.5).alias("median_txn_size_usd"),
        F.countDistinct("user_id").alias("unique_users"),
        F.sum(F.when(F.col("txn_type") == "chargeback", 1).otherwise(0)).alias("chargeback_count"),
        F.sum(F.when(F.col("txn_type") == "refund", 1).otherwise(0)).alias("refund_count"),
    )
)
```

---

## 4.3 — Fraud Analytics Dataset (`src/jobs/stage5_aggregation.py` — Part 3)

### Output: `output/fraud_analytics/` (Partitioned by `txn_date`)

```python
def build_fraud_analytics_dataset(enriched_df: DataFrame) -> DataFrame:
    """
    Transactions joined with fraud labels (where available):
    
    - All computed features (velocity, behavioral, risk)
    - fraud_label (fraud/not_fraud)
    - fraud_type (account_takeover/card_fraud/friendly_fraud/merchant_fraud)
    - label_source
    
    Additional derived metrics:
    - feature_vector: struct containing all numeric features for ML
    - anomaly_score: composite risk score = 
        (device_risk_score * 0.3 + 
         merchant_risk_score_numeric * 25 * 0.2 +
         user_risk_score / 10 * 0.2 +
         cross_border_flag * 20 * 0.15 +
         is_new_device * 15 * 0.15)
    
    Filter: Include ALL transactions that have fraud labels.
    Also include unlabeled transactions with anomaly_score > 50 for investigation.
    """
```

---

## 4.4 — Compliance Reports (`src/jobs/stage6_output.py`)

### 4.4.1 AML Suspicious Activity Report

```python
def generate_aml_report(enriched_df: DataFrame) -> DataFrame:
    """
    Output: output/compliance/aml_suspicious_activity/
    
    Rule 1: Single transactions > $10,000 USD
    - Direct filter: amount_usd > 10000
    - Sample hits: TXN-20240115-014 ($15,000), TXN-20240116-013 ($12,500)
    
    Rule 2: Structuring Detection
    - Users with 3+ transactions in 24h where:
      - Each individual amount < $10,000
      - But sum > $10,000
    - Implementation: Window function over user_id, 24h range
    - Sample hit: USR-004 on Jan 15 ($9,500 + $9,800 = $19,300, 2 txns)
      → Only 2 txns, not 3+ so borderline. On Jan 15+16 combined: 4 txns
    
    Rule 3: High-risk country transactions
    - High-risk countries list: ['RU', 'IR', 'KP', 'SY', 'CU', 'VE', 'MM', 'BY']
    - Sample hit: TXN-20240116-013 (US→RU, $12,500)
    
    Rule 4: Unusual patterns
    - Multiple transactions to same merchant within 5 minutes
    - Same amount repeated 3+ times in 24h
    
    Output columns:
    - All transaction fields
    - alert_type: 'large_transaction' | 'structuring' | 'high_risk_country' | 'unusual_pattern'
    - alert_severity: 'critical' | 'high' | 'medium'
    - triggered_rules: array of rule IDs
    """
```

### 4.4.2 Daily Reconciliation Report

```python
def generate_reconciliation_report(enriched_df: DataFrame) -> DataFrame:
    """
    Output: output/compliance/daily_reconciliation/
    
    Per day:
    - Transaction counts by status (completed, failed, pending, reversed)
    - Total volume by currency (original amounts)
    - Total volume in USD
    - Failed transaction breakdown by failure_reason
    - Data quality summary:
      - Records processed
      - Records quarantined
      - DQ check pass rates
    """
```

---

## 4.5 — Data Quality Metrics Report (`output/data_quality/`)

```python
def generate_dq_metrics(all_dq_results: List[DataQualityResult]) -> DataFrame:
    """
    Consolidate all DQ results from all stages:
    
    - Records processed/failed per source
    - Schema drift detection results
    - Freshness metrics (lag between txn_timestamp and processing time)
    - Anomaly detection results (exchange rates)
    - Duplicate detection results
    - Referential integrity results
    
    Output as Parquet + human-readable summary CSV
    """
```

---

## 4.6 — Tests

### Unit Tests

#### `test_user_daily_agg.py`
| Test | What It Validates |
|------|-------------------|
| `test_usr001_jan15_txn_count` | 3 transactions |
| `test_usr001_jan15_total_usd` | $2600 (150 + 2500 - 50) |
| `test_usr001_jan15_payment_count` | 2 payments |
| `test_usr001_jan15_refund_count` | 1 refund |
| `test_usr001_jan15_unique_merchants` | 2 (MER-001, MER-002) |
| `test_usr001_jan15_success_rate` | 1.0 |
| `test_usr004_jan15_channel_breakdown` | api_count = 2, api_amount > 0 |
| `test_fraud_rate_with_labels` | USR-001 Jan 15: 0/2 = 0.0 |
| `test_fraud_rate_without_labels` | Users with no labels → NULL fraud_rate |

#### `test_merchant_daily_agg.py`
| Test | What It Validates |
|------|-------------------|
| `test_mer001_jan15_volume` | 2 payments + 1 refund |
| `test_mer001_jan15_unique_users` | 2 (USR-001, USR-005) |
| `test_mer010_chargeback_rate` | 1 chargeback / total txns |
| `test_cube_rollup_subtotals_present` | NULL merchant_id rows exist (grand totals) |
| `test_median_txn_size` | percentile_approx produces reasonable value |

#### `test_compliance.py`
| Test | What It Validates |
|------|-------------------|
| `test_aml_large_transaction_detected` | TXN-014 ($15K) and TXN-20240116-013 ($12.5K) flagged |
| `test_aml_high_risk_country_detected` | US→RU transaction flagged |
| `test_structuring_detection_usr004` | USR-004 pattern detected (multiple sub-$10K txns) |
| `test_reconciliation_status_breakdown` | completed/failed/pending counts match |
| `test_reconciliation_currency_volumes` | USD, EUR, GBP, etc. all represented |
| `test_reconciliation_failure_reasons` | insufficient_funds for TXN-008 |
| `test_alert_severity_assignment` | Large+high-risk-country = critical |

#### `test_dq_metrics.py`
| Test | What It Validates |
|------|-------------------|
| `test_dq_report_has_all_stages` | Results from stage1, stage2, stage3 present |
| `test_dq_report_columns` | Expected columns in DQ output |
| `test_dq_pass_rates_reasonable` | No check has 0% pass rate on sample data |

### Integration Tests

#### `test_stage5_6_e2e.py`
| Test | What It Validates |
|------|-------------------|
| `test_user_daily_agg_output_exists` | Parquet written and readable |
| `test_merchant_daily_agg_output_exists` | Parquet written and readable |
| `test_fraud_analytics_output_exists` | Parquet written and readable |
| `test_compliance_aml_output_exists` | AML report written |
| `test_compliance_reconciliation_output_exists` | Reconciliation report written |
| `test_dq_metrics_output_exists` | DQ metrics written |
| `test_all_outputs_partitioned_correctly` | Partition columns verified |
| `test_no_regressions` | All Phase 1-3 tests still pass |

---

## Success Metrics

| Metric | Target | How to Verify |
|--------|--------|---------------|
| User daily agg correct for all users | ✅ Spot-check 3 users | Manual verification tests |
| Merchant daily agg correct | ✅ Spot-check 3 merchants | Manual verification tests |
| CUBE/ROLLUP subtotals present | ✅ Grand total rows exist | `test_cube_rollup_subtotals_present` |
| AML report catches known flags | ✅ 2+ alerts generated | `test_aml_*` tests |
| Structuring detection works | ✅ USR-004 pattern caught | `test_structuring_detection_usr004` |
| Reconciliation balances | ✅ Sum matches total | Cross-check test |
| All 6 output directories populated | ✅ Files exist | `test_*_output_exists` tests |
| No regressions | ✅ All prior tests pass | Full suite run |
| Test count cumulative | ≥ 95 tests | `pytest --co -q` |

---

## Key Design Decisions

1. **Conditional aggregation over multiple passes** — Single GROUP BY with `CASE WHEN` for type/channel breakdowns. 1 pass instead of 4.
2. **CUBE for multi-level rollups** — Demonstrates advanced Spark aggregation. Produces merchant×date, merchant×ALL, ALL×date, ALL×ALL in one shot.
3. **percentile_approx for medians** — Exact median requires full sort. `percentile_approx` is O(n) and accurate to 1% at production scale.
4. **NULL fraud_rate vs 0.0** — If no labels exist for a user, fraud_rate is NULL (unknown), not 0.0 (no fraud). Semantic distinction matters for downstream consumers.
5. **Composite anomaly_score** — Weighted sum of normalized risk signals. Tunable weights make it adaptable without code changes.

---

## Execution Order

```
1. Implement user daily aggregates in stage5_aggregation.py
2. Write test_user_daily_agg.py → make tests pass
3. Implement merchant daily aggregates with CUBE/ROLLUP
4. Write test_merchant_daily_agg.py → make tests pass
5. Implement fraud analytics dataset builder
6. Implement AML compliance report (structuring detection key)
7. Implement daily reconciliation report
8. Write test_compliance.py → make tests pass
9. Implement DQ metrics consolidation
10. Write test_dq_metrics.py → make tests pass
11. Implement stage6_output.py (write all outputs)
12. Write test_stage5_6_e2e.py → make tests pass
13. Verify: pytest -v --tb=short → ALL GREEN (Phase 1-4)
```
