# ZTO Transaction Analytics & Fraud Detection Pipeline Architecture

This document describes the architecture, data flow, and design decisions for the PayFlow Financial Transaction Analytics & Fraud Detection Pipeline.

---

## 1. System Design & Data Flow

The pipeline is designed as a multi-stage batch processing architecture using Apache Spark (PySpark), capable of running locally or on AWS Glue 4.0.

```mermaid
graph TD
    Raw[Raw JSON/CSV Data Sources] --> Ingest[Stage 1: Ingestion & Schema Enforcement]
    Ingest --> DQ[Data Quality Engine]
    DQ -->|Pass| Staged[Staged Parquet: output/staged/]
    DQ -->|Fail/Quarantine| Quarantine[Quarantine Parquet: output/quarantine/]
    DQ -->|DQ Logs| DQReport[DQ Reports: output/data_quality/]
```

### Pipeline Stages
1. **Stage 1: Ingestion & Schema Enforcement**
   - Reads raw data from 6 separate sources.
   - Enforces predefined structural schemas.
   - Performs initial data cleaning (e.g. flattening payment structs, parsing timestamps).
   - Validates data via the Data Quality Engine.
   - Persists clean records to `output/staged/` and flags anomalies/quarantines invalid records.

---

## 2. Key Design Decisions

### 2.1 — DecimalType over DoubleType for Money
- **Decision**: All financial amounts are cast to `DecimalType(18,2)` and exchange rates to `DecimalType(10,6)`.
- **Rationale**: IEEE 754 floating-point numbers (`DoubleType`) introduce non-deterministic rounding errors during aggregation. Financial calculations require absolute precision.

### 2.2 — Explicit Schemas, Never Infer
- **Decision**: Every raw data reader is instantiated with an explicit PySpark `StructType` schema.
- **Rationale**: Schema inference is non-deterministic, slow (requires scanning data), and prone to silent failures when upstream source formats change. Explicit schemas guarantee structural integrity.

### 2.3 — Quarantine over Reject
- **Decision**: Instead of dropping records that fail critical data quality constraints (like invalid currency codes or missing IDs), these records are redirected to the quarantine zone (`output/quarantine/`).
- **Rationale**: Prevents data loss, maintains a full audit trail, and enables developers/analysts to inspect and resolve data issues without blocking the entire pipeline.

### 2.4 — UTC Timezone Enforcement
- **Decision**: All timestamps are parsed as UTC, and Spark sessions are explicitly configured with `spark.sql.session.timeZone=UTC`.
- **Rationale**: Avoids timezone shift bugs when running on localized environments versus cloud environments (AWS Glue).

### 2.5 — Staged Outputs as Parquet
- **Decision**: Intermediate outputs are persisted as compressed columnar Parquet files.
- **Rationale**: Columnar storage optimizes subsequent read performance and reduces storage costs. Using file-based staging decouples pipeline stages, making the system highly modular and easily re-runnable (idempotent).

---

## 3. Platform & Compatibility Configurations

To support seamless local execution on Windows environments alongside production execution on AWS Glue:
- **JVM Java Security Manager**: Confirmed local JVM arguments (`-Djava.security.manager=allow`) to bypass security restriction warnings on newer JDK versions.
- **Spark Python Worker Daemon**: Set `spark.python.use.daemon = false` in local environments to prevent PySpark from launching a POSIX-signal dependent daemon process on Windows, avoiding worker socket startup crashes.
