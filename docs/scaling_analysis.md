# PayFlow Pipeline Scaling & Performance Analysis

This document provides a scaling analysis, capacity planning, and database query optimization strategy for deploying the PayFlow pipeline at enterprise production scale.

---

## 1. Production Sizing Estimates

Our target production volume is estimated at **50 million transactions per day**.

### Data Volume Projections
- **Raw Transaction Logs:** 50,000,000 transactions/day × 1 KB/record = **50 GB raw data / day**.
- **Enriched Transaction Data:** Storing additional dimensions (user geo, device telemetry, 21 risk features) increases record size to ~3 KB.
  - 50,000,000 × 3 KB = **150 GB enriched parquet / day** (uncompressed).
  - Parquet Snappy compression (~3:1 ratio) yields **~50 GB storage / day**.
- **Yearly Projections:**
  - Raw Ingest: ~18.25 TB / year.
  - Enriched: ~18.25 TB / year (compressed).
  - Daily Rollups (User/Merchant Aggregates): ~2 TB / year.
  - **Total Storage Requirement:** **~40 TB / year** (with replication and versioning, budget **~55 TB / year**).

---

## 2. DPU & Cluster Compute Capacity Planning

### Recommended AWS Glue Cluster Configuration
For Stage 4 (Feature Engineering), which executes complex window aggregations over 30-day historical intervals, we recommend the following cluster sizing:
- **Worker Type:** `G.2X` (each worker provides 8 vCPUs, 32 GB RAM, 128 GB EBS).
- **Number of Workers:** 20 workers (equivalent to **320 Data Processing Units (DPUs)**).
- **Auto-scaling:** Enabled (minimum 2 workers, maximum 20 workers) to optimize cost during low-volume windows.
- **Estimated SLA Execution Time:** **~45 minutes** for daily run.

---

## 3. Spark Performance Optimization Strategy

### 3.1 — Partitioning & Bucketing Strategy
- **Partitioning:**
  - `enriched_transactions`: Partitioned by `txn_date` and `source_country`. This matches typical query access patterns where analysts query data by day and geographical corridor.
  - `user_daily_agg` and `merchant_daily_agg`: Partitioned by `agg_date`.
- **Bucketing:**
  - Bucket `enriched_transactions` and `users` dimensions by `user_id` into **256 buckets**. This pre-groups data on the join key, completely eliminating the expensive Shuffle exchange phase during transaction-to-user joins and rolling user velocity window computations.

### 3.2 — Join Optimizations
- **Broadcast Hash Join:**
  - Applicable to `merchants` dimension (~100 MB) and `exchange_rates` (~10 MB).
  - Since these are small, they are broadcasted to all workers via `broadcast()` functions. This avoids moving the large fact table across the network.
- **Sort-Merge Join:**
  - Applicable to `users` dimension (~20 GB).
  - Pre-sorting and bucketing both tables by `user_id` allows Spark to join them in linear time without any network shuffling.

### 3.3 — Z-Ordering / Multi-Dimensional Indexing
When writing final Parquet outputs, apply **Z-Ordering on (`user_id`, `txn_timestamp`)**. This reorganizes the physical layout of Parquet files so that data points matching specific user-timestamp ranges are located within the same file block, enabling Athena/Glue to skip up to 90% of files during query execution.

### 3.4 — Adaptive Query Execution (AQE)
Enable AQE settings in SparkSession to automatically optimize query plans at runtime:
```python
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
```
This merges small partitions dynamically and splits skewed partitions to prevent single-worker bottlenecks.
