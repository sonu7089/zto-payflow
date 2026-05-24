# ZTO PayFlow - Transaction Analytics & Fraud Pipeline Architecture

This document describes the system design, data flow, key technical design decisions, security controls, and scaling strategy for the PayFlow financial transaction processing and analytics platform.

---

## 1. System Overview

PayFlow is a high-throughput, idempotent data processing pipeline built in PySpark. It ingests transactional raw data from multiple sources, enforces schemas, conducts data quality verification, resolves point-in-time dimensions using Slowly Changing Dimensions (SCD Type 2), normalizes currency amounts to USD, computes behavioral risk features, aggregates key metrics, and exports clean, analytics-ready files.

```mermaid
graph TD
    %% Source Systems
    subgraph Sources [Source Systems]
        S1[Transactions JSON]
        S2[Users JSON]
        S3[Merchants JSON]
        S4[Devices JSON]
        S5[Rates JSON]
        S6[Fraud Labels JSON]
    end

    %% Pipeline Stages
    subgraph Stages [ETL Pipeline Stages]
        Stage1[Stage 1: Ingestion & Schema Enforcement]
        Stage2[Stage 2: Dimension Resolution - SCD2 & Rates]
        Stage3[Stage 3: Transaction Enrichment]
        Stage4[Stage 4: Feature Engineering]
        Stage5[Stage 5: Daily Aggregations]
        Stage6[Stage 6: Output & Export]
    end

    %% Storage & Destinations
    subgraph Storage [AWS Storage Tier]
        R_S3[Raw S3 Bucket]
        ST_S3[Staged S3 Bucket]
        O_S3[Output S3 Bucket]
        Q_S3[Quarantine S3 Bucket]
    end

    subgraph Analytics [Athena / BI Consumption]
        DB[Glue Catalog Database]
        AT[Athena Queries Q1-Q12]
    end

    %% Connections
    Sources --> R_S3
    R_S3 --> Stage1
    Stage1 --> ST_S3
    Stage1 -- Invalid Records --> Q_S3
    ST_S3 --> Stage2
    Stage2 --> O_S3
    Stage2 --> Stage3
    Stage3 --> Stage4
    Stage4 --> Stage5
    Stage5 --> Stage6
    Stage6 --> O_S3
    O_S3 --> DB
    DB --> AT
```

---

## 2. Pipeline Stages & Data Flow

The pipeline is organized into six consecutive stages, ensuring linear dependency and clean separation of concerns.

### Stage 1: Ingestion & Schema Enforcement (`stage1_ingestion.py`)
- **Action:** Reads raw JSON logs from the landing zone (S3 Raw bucket).
- **Enforcement:** Explicitly applies PySpark `StructType` schemas defined in `src/lib/schemas.py`. No schema inference.
- **Data Quality:** Conducts Null Check and Type Validity checks via the custom Data Quality Engine (`src/lib/data_quality.py`).
- **Isolation:** Invalid/malformed records are quarantined to S3 Quarantine; clean files are written to S3 Staged as Parquet.

### Stage 2: Dimension Resolution (`stage2_dimensions.py`)
- **Action:** Validates and resolves slowly changing dimensions (SCD Type 2) for users and merchants.
- **SCD2 Handler:** Uses the Point-In-Time Join logic in `src/lib/scd_handler.py` to match transaction timestamps against dimension validity boundaries (`valid_from` <= `txn_timestamp` < `valid_to`).
- **Currency Conversion:** Resolves exchange rates using `src/lib/currency_converter.py`, mapping transaction currencies to USD at midnight boundaries.

### Stage 3: Transaction Enrichment (`stage3_enrichment.py`)
- **Action:** Joins the core transactions with resolved user, merchant, and device dimension tables using left-outer joins (ensuring no transaction records are lost if dimension keys are missing).
- **Result:** Writes enriched transactions to S3 Staged.

### Stage 4: Feature Engineering (`stage4_features.py`)
- **Action:** Computes 21 analytical features spanning transactional velocity (1h, 24h, 7d, 30d rolling windows), user device profiles, merchant change metrics, and risk factors.
- **Result:** Saves the feature-enriched transactions in parquet format partitioned by `txn_date` and `source_country`.

### Stage 5: Daily Aggregations (`stage5_aggregation.py`)
- **Action:** Generates user daily and merchant daily aggregations (payment counts, total USD volumes, success/decline ratios).
- **Result:** Saves daily rollups partitioned by `agg_date` to S3 Output.

### Stage 6: Output & Export (`stage6_output.py`)
- **Action:** Prepares the compliance datasets (`compliance_aml`, `data_quality_metrics`, `fraud_analytics`) and handles final serialization.
- **Result:** Exports compliance tables to S3 Output.

---

## 3. Key Design Decisions

### Configuration Over Hardcoding
All business rules (high-risk countries, AML thresholds), feature windows, DQ settings, and path structures are loaded dynamically from environment-specific configuration files (`local.yaml` / `production.yaml` and `feature_config.yaml`). Config parameters are always passed as function arguments.

### Precision for Financial Fields
No floating-point fields (`DoubleType` / `FloatType`) are used for currency calculations. All currency amounts are stored and computed using `DecimalType(18, 2)` (amounts) and `DecimalType(10, 6)` (exchange rates) to prevent IEEE 754 precision loss.

### Quarantining Over Silently Dropping
Data quality failures (null primary keys, invalid formats, unconvertible amounts) are routed to a separate quarantine output folder with a metadata category tag. This prevents data loss and simplifies audit reviews.

### Idempotency & Re-runnability
Each stage is fully idempotent. If rerun with the same input datasets, it overwrites the corresponding partitions without leaving duplicate files or corrupting metrics.

---

## 4. Security & Compliance Controls

### Least-Privilege IAM Policies
IAM roles for Glue job executors do not use wildcard resource patterns (`*`) for data operations. Policies are tightly scoped to specific project S3 buckets (`user2-payflow-*`) and prefix-specific Glue databases (`user2_payflow_database`).

### Data Encryption
All S3 buckets are encrypted by default using SSE-S3 (`AES256`).

### AML Regulatory Compliance
The compliance module monitors structuring behaviors (splitting transactions under the $10,000 threshold to evade reporting limits) and transactions to high-risk sanctioned regions. Violations automatically generate structured alerts in the compliance database.
