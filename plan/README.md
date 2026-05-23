# ZTO Data Engineering Assignment

## Financial Transaction Analytics & Fraud Detection Pipeline

**Duration:** 3 days
**Level:** Data Engineer

---

## Business Problem Statement

**Company:** PayFlow - A digital payments platform

**Context:**
PayFlow processes 50M+ transactions daily across 15 countries. The Risk & Analytics teams need a robust data pipeline that:
1. Consolidates transaction data with enrichment from multiple dimension tables
2. Generates real-time fraud detection features for the ML team
3. Produces regulatory compliance reports (anti-money laundering)
4. Handles multi-currency transactions with historical exchange rates

**Critical Business Requirements:**
- Transactions must be enriched and available for analysis within 4 hours of occurrence
- Fraud detection features must be computed with multiple time windows (1hr, 24hr, 7day, 30day)
- All monetary values must be normalized to USD for reporting
- Must maintain full audit trail for regulatory compliance
- Historical dimension changes must be tracked (SCD Type 2)

**Your Task:**
Design and implement a production-grade batch pipeline that handles complex data engineering challenges including slowly changing dimensions, multi-currency normalization, feature engineering, and compliance reporting.

---

## Dataset Details

### Source Systems Overview

You are provided with sample data from 6 interconnected source systems.

### 1. Transactions (`sample_data/transactions/`)

**Source:** Core payment processing system
**Format:** JSON (nested, with arrays)
**Volume:** Daily partitioned, ~50M records/day in production
**Challenges:** Multi-currency, nested payment details, some records span midnight (timezone issues)

| Field | Type | Description |
|-------|------|-------------|
| txn_id | string | Unique transaction identifier |
| user_id | string | Initiating user reference |
| merchant_id | string | Receiving merchant reference |
| txn_type | string | payment/refund/chargeback/transfer |
| amount | decimal | Transaction amount |
| currency | string | ISO 4217 currency code |
| txn_timestamp | timestamp | When transaction occurred (UTC) |
| source_country | string | ISO 3166-1 alpha-2 country code |
| dest_country | string | Destination country |
| channel | string | mobile_app/web/api/pos |
| device_id | string | Device fingerprint reference |
| payment_method | object | Nested payment details |
| payment_method.type | string | card/bank_transfer/wallet/crypto |
| payment_method.card_brand | string | visa/mastercard/amex (nullable) |
| payment_method.card_last4 | string | Last 4 digits (nullable) |
| payment_method.bank_code | string | Bank identifier (nullable) |
| metadata | object | Additional key-value pairs |
| status | string | pending/completed/failed/reversed |
| failure_reason | string | Reason if failed (nullable) |
| created_at | timestamp | Record creation time |

### 2. Merchants (`sample_data/merchants/`)

**Source:** Merchant onboarding system
**Format:** CSV with versioning
**Challenge:** SCD Type 2 - merchants change risk_category and mcc_code over time

| Field | Type | Description |
|-------|------|-------------|
| merchant_id | string | Merchant identifier |
| merchant_name | string | Business name |
| mcc_code | string | Merchant Category Code |
| risk_category | string | low/medium/high/critical |
| onboarding_date | date | When merchant joined |
| country | string | Merchant country |
| is_verified | boolean | KYC verification status |
| valid_from | timestamp | SCD2: Record effective start |
| valid_to | timestamp | SCD2: Record effective end (null if current) |
| is_current | boolean | SCD2: Current record flag |

### 3. Users (`sample_data/users/`)

**Source:** Identity & Access Management
**Format:** JSON
**Challenge:** SCD Type 2 - users change kyc_level and risk_score over time

| Field | Type | Description |
|-------|------|-------------|
| user_id | string | User identifier |
| email_hash | string | Hashed email (PII protection) |
| phone_country_code | string | Phone country code |
| registration_date | date | Account creation date |
| kyc_level | string | none/basic/enhanced/full |
| risk_score | int | Internal risk score (0-1000) |
| account_status | string | active/suspended/closed |
| user_country | string | User's country |
| valid_from | timestamp | SCD2: Record effective start |
| valid_to | timestamp | SCD2: Record effective end |
| is_current | boolean | SCD2: Current record flag |

### 4. Device Fingerprints (`sample_data/device_fingerprints/`)

**Source:** Fraud detection system
**Format:** JSON
**Challenge:** Sparse data, many nullable fields, device sharing detection

| Field | Type | Description |
|-------|------|-------------|
| device_id | string | Device fingerprint hash |
| device_type | string | mobile/desktop/tablet/unknown |
| os | string | Operating system |
| os_version | string | OS version |
| browser | string | Browser name (nullable) |
| screen_resolution | string | Screen dimensions |
| timezone_offset | int | UTC offset in minutes |
| language | string | Browser/device language |
| is_emulator | boolean | Emulator detection flag |
| is_rooted | boolean | Root/jailbreak detection |
| first_seen | timestamp | First time device was seen |
| last_seen | timestamp | Most recent activity |
| user_ids | array | List of user_ids that used this device |

### 5. Fraud Labels (`sample_data/fraud_labels/`)

**Source:** Manual review & chargeback system
**Format:** CSV
**Challenge:** Labels arrive 30-90 days after transaction, sparse (only ~0.1% of transactions)

| Field | Type | Description |
|-------|------|-------------|
| txn_id | string | Transaction reference |
| label | string | fraud/not_fraud |
| fraud_type | string | account_takeover/card_fraud/friendly_fraud/merchant_fraud (nullable) |
| label_source | string | chargeback/manual_review/ml_confirmed |
| label_date | date | When label was assigned |
| reviewer_id | string | Who assigned the label (nullable) |

### 6. Exchange Rates (`sample_data/exchange_rates/`)

**Source:** Financial data provider
**Format:** CSV
**Challenge:** Historical rates needed for accurate conversion, rates change intraday

| Field | Type | Description |
|-------|------|-------------|
| rate_date | date | Rate effective date |
| rate_hour | int | Hour of day (0-23) for intraday rates |
| from_currency | string | Source currency code |
| to_currency | string | Target currency (always USD) |
| exchange_rate | decimal | Conversion rate |
| source | string | Rate provider |

---

## Technical Requirements

### Mandatory Spark Concepts

You MUST demonstrate proficiency in:

1. **Complex Joins**
   - Point-in-time joins for SCD Type 2 dimensions
   - Range joins for exchange rate lookup
   - Self-joins for velocity calculations

2. **Window Functions (Advanced)**
   - Multiple window specifications in single query
   - Running totals with different time windows
   - Lag/Lead for sequence analysis
   - Dense ranking for deduplication

3. **UDFs & Complex Types**
   - Custom UDFs for currency normalization
   - Working with arrays and maps
   - Exploding nested structures
   - Struct manipulation

4. **Aggregations**
   - Multi-level rollups (CUBE/ROLLUP)
   - Approximate distinct counts
   - Percentile calculations
   - Conditional aggregations

5. **Optimization**
   - Bucketing for frequent join keys
   - Z-ordering for multi-dimensional queries
   - Adaptive query execution tuning
   - Skew handling for high-cardinality joins

### Data Engineering Challenges

#### 1. SCD Type 2 Handling (Critical)
- Join transactions with the correct historical version of merchant and user records
- Transaction at time T must use dimension values valid at time T
- Implement efficient point-in-time lookup

#### 2. Multi-Currency Normalization
- Convert all transaction amounts to USD
- Use hourly exchange rate closest to (but not after) transaction time
- Handle missing exchange rates gracefully (use daily fallback)
- Store both original and normalized amounts

#### 3. Feature Engineering for Fraud Detection
Generate the following features for each transaction:

**Velocity Features (per user):**
| Feature | Description |
|---------|-------------|
| txn_count_1h | Transaction count in last 1 hour |
| txn_count_24h | Transaction count in last 24 hours |
| txn_count_7d | Transaction count in last 7 days |
| txn_amount_1h | Total amount (USD) in last 1 hour |
| txn_amount_24h | Total amount (USD) in last 24 hours |
| unique_merchants_24h | Distinct merchants in last 24 hours |
| unique_countries_24h | Distinct destination countries in last 24 hours |
| unique_devices_7d | Distinct devices used in last 7 days |

**Behavioral Features:**
| Feature | Description |
|---------|-------------|
| is_new_merchant | First transaction with this merchant |
| is_new_device | First transaction from this device |
| is_new_country | First transaction to this country |
| time_since_last_txn | Seconds since user's last transaction |
| amount_vs_avg_30d | Current amount / user's 30-day average |
| is_round_amount | Amount is a round number (100, 500, 1000, etc.) |

**Risk Indicators:**
| Feature | Description |
|---------|-------------|
| merchant_risk_score | Merchant's risk category as numeric |
| user_risk_score | User's current risk score |
| device_risk_score | Calculated from device attributes |
| cross_border_flag | source_country != dest_country |
| high_risk_mcc | MCC in high-risk category list |

#### 4. Late-Arriving Data & Reprocessing
- Fraud labels arrive 30-90 days after transactions
- Design for efficient backfill when labels arrive
- Implement incremental processing with replay capability

#### 5. Data Quality & Anomaly Detection
- Detect and flag anomalous exchange rates (>10% deviation from previous day)
- Identify duplicate transactions (same user, merchant, amount within 1 minute)
- Quarantine transactions with invalid currency codes
- Track data quality metrics over time

#### 6. Compliance & Audit Requirements
- Maintain full lineage of all transformations
- Generate audit logs for data access
- Support point-in-time reconstruction of any historical state
- Implement data retention policies (mask PII after 7 years)

---

## Output Requirements

### 1. Enriched Transactions (`output/enriched_transactions/`)
**Partitioned by:** `txn_date`, `source_country`

Contains:
- All original transaction fields
- Denormalized merchant attributes (point-in-time)
- Denormalized user attributes (point-in-time)
- USD normalized amount
- Exchange rate used
- All computed fraud features
- Data quality flags

### 2. User Daily Aggregates (`output/user_daily_agg/`)
**Partitioned by:** `agg_date`

Per user per day:
- Total transactions, amount (USD)
- By transaction type breakdown
- By channel breakdown
- Unique merchants, devices, countries
- Success/failure rates
- Fraud rate (if labels available)

### 3. Merchant Daily Aggregates (`output/merchant_daily_agg/`)
**Partitioned by:** `agg_date`

Per merchant per day:
- Total transactions, amount (USD)
- Unique users
- Chargeback rate
- Refund rate
- Average transaction size
- Geographic distribution

### 4. Fraud Analytics Dataset (`output/fraud_analytics/`)
**Partitioned by:** `txn_date`

Transactions joined with fraud labels (where available):
- All features computed
- Label and fraud_type
- Feature importance inputs for ML team

### 5. Compliance Reports (`output/compliance/`)

**AML Suspicious Activity Report:**
- Transactions > $10,000 USD
- Multiple transactions summing > $10,000 in 24h (structuring detection)
- Transactions to/from high-risk countries
- Unusual patterns flagged

**Daily Reconciliation Report:**
- Transaction counts by status
- Total volume by currency
- Failed transaction analysis
- Data quality summary

### 6. Data Quality Metrics (`output/data_quality/`)
- Records processed/failed per source
- Schema drift detection
- Freshness metrics
- Anomaly detection results
- Duplicate detection results

---

## Business Analysis Requirements

Answer the following questions with Athena SQL queries:

### Transaction Analytics (Q1-Q4)

**Q1. Daily Transaction Volume Trend**
Show daily transaction count, total USD volume, and average transaction size for the date range. Include day-over-day percentage change.

**Q2. Transaction Distribution by Payment Method and Channel**
Create a pivot showing transaction count and volume by payment_method.type (rows) and channel (columns).

**Q3. Geographic Flow Analysis**
Show top 10 country-to-country transaction corridors by volume. Include transaction count, total USD amount, and average amount.

**Q4. Hourly Transaction Pattern**
Analyze transaction patterns by hour of day. Identify peak hours and calculate what percentage of daily volume occurs in each hour.

### User Behavior Analytics (Q5-Q7)

**Q5. User Segmentation by Activity**
Segment users into: Power (>100 txns), Regular (10-100 txns), Occasional (2-9 txns), One-time (1 txn). Show count, total volume, and avg transaction size per segment.

**Q6. User Velocity Analysis**
Find users with unusual velocity patterns: >20 transactions in any single hour. List user_id, max hourly count, total daily transactions, and whether any were flagged as fraud.

**Q7. Cross-Border Transaction Analysis**
Compare domestic vs cross-border transactions: volume, average amount, success rate, and fraud rate (where labels exist).

### Fraud & Risk Analytics (Q8-Q10)

**Q8. Fraud Rate by Merchant Category**
Calculate fraud rate (fraudulent transactions / total transactions) by MCC code. Only include MCCs with >10 transactions. Rank by fraud rate.

**Q9. Device Risk Analysis**
Analyze fraud rates by device characteristics: is_emulator, is_rooted, device_type. Identify highest risk device profiles.

**Q10. Feature Correlation with Fraud**
For transactions with fraud labels, calculate average values of key features (txn_amount_24h, unique_merchants_24h, is_new_device, etc.) comparing fraud vs non-fraud. Identify which features show the largest difference.

### Compliance Analytics (Q11-Q12)

**Q11. Structuring Detection**
Identify potential structuring: users with 3+ transactions in a 24-hour period where individual amounts are <$10,000 but sum exceeds $10,000. List user_id, transaction count, total amount, and time window.

**Q12. High-Risk Corridor Monitoring**
For transactions involving high-risk countries (provide a list), show: daily volume trend, average transaction size, unique users, and comparison to platform average.

---

## Performance Requirements

### Scale Considerations

| Dataset | Sample Size | Production Scale |
|---------|-------------|------------------|
| Transactions | ~30 records | 50M+ records/day |
| Merchants | ~18 records | 500K+ records |
| Users | ~17 records | 100M+ records |
| Device Fingerprints | ~17 records | 500M+ records |
| Exchange Rates | ~47 records | 10K+ records/day |

*Note: Sample data is intentionally small. Design your solution for production scale.*

### Optimization Requirements

1. **Bucketing Strategy**
   - Bucket transactions by user_id for efficient velocity calculations
   - Design bucket count for production scale

2. **Partition Strategy**
   - Justify partition columns for each output
   - Consider query patterns for partition pruning

3. **Join Optimization**
   - Document broadcast join decisions
   - Handle skewed user_ids (power users)
   - Optimize range joins for exchange rates

4. **Incremental Processing**
   - Design for daily incremental runs
   - Support efficient backfill for historical reprocessing
   - Handle late-arriving fraud labels

5. **Resource Estimation**
   - Provide cluster sizing recommendations
   - Memory requirements for feature engineering
   - Storage estimates for 1 year of data

---

## Deliverables

```
submission/
├── README.md                     # Setup and execution guide
├── ARCHITECTURE.md               # Design decisions document
├── terraform/
│   ├── main.tf
│   ├── variables.tf
│   ├── outputs.tf
│   └── modules/
│       ├── s3/
│       ├── glue/
│       ├── iam/
│       └── monitoring/
├── src/
│   ├── jobs/
│   │   ├── stage1_ingestion.py
│   │   ├── stage2_dimensions.py
│   │   ├── stage3_enrichment.py
│   │   ├── stage4_features.py
│   │   ├── stage5_aggregation.py
│   │   └── stage6_output.py
│   ├── lib/
│   │   ├── scd_handler.py        # SCD Type 2 logic
│   │   ├── currency_converter.py # Exchange rate handling
│   │   ├── feature_engine.py     # Feature calculations
│   │   ├── data_quality.py       # Quality checks
│   │   └── utils.py
│   └── tests/
│       ├── unit/
│       └── integration/
├── orchestration/
│   ├── dags/ or step_functions/
│   └── schedules.yaml
├── analysis/
│   ├── queries/
│   │   ├── q01_daily_volume.sql
│   │   ├── q02_payment_channel_pivot.sql
│   │   └── ... (q03-q12)
│   ├── results/
│   └── INSIGHTS.md
├── config/
│   ├── schema_definitions/
│   ├── feature_config.yaml
│   └── environments/
├── monitoring/
│   ├── dashboards/
│   └── alerts/
└── docs/
    ├── data_dictionary.md
    ├── feature_documentation.md
    ├── runbook.md
    └── scaling_analysis.md
```

---

## Getting Started

1. Study the data relationships carefully - especially SCD Type 2 dimensions
2. Start with a data exploration notebook
3. Implement SCD join logic first - this is foundational
4. Build incrementally: ingestion → enrichment → features → aggregation
5. Test each stage thoroughly before moving to the next
6. Document your assumptions

**Good luck!**

---

*This assignment tests intermediate-to-advanced data engineering skills. The complexity lies in correctly handling temporal data, multi-currency calculations, and feature engineering at scale.*
