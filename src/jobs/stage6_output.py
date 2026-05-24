import os
import csv
import logging
from datetime import datetime, timezone
from decimal import Decimal
from typing import List, Dict, Any
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, DoubleType, TimestampType, DateType, DecimalType
)
from src.lib.data_quality import DataQualityEngine

logger = logging.getLogger(__name__)

def generate_aml_report(enriched_df: DataFrame, config: dict) -> DataFrame:
    """Generates the AML Suspicious Activity Report based on transaction logic.
    
    Rules:
      - Rule 1: Large transactions (> aml_threshold_usd)
      - Rule 2: Structuring detection (3+ transactions within structuring_window_hours 
        where each < aml_threshold_usd but sum > aml_threshold_usd)
      - Rule 3: High-risk country transactions (dest_country or source_country in high_risk_countries)
      - Rule 4: Unusual patterns:
        - Same merchant within 5 minutes
        - Same amount repeated 3+ times in 24 hours
    """
    aml_threshold = config["compliance"]["aml_threshold_usd"]
    structuring_window_hours = config["compliance"]["structuring_window_hours"]
    structuring_min_count = config["compliance"]["structuring_min_txn_count"]
    high_risk_countries = config["compliance"]["high_risk_countries"]
    
    # Pre-calculate time indicators for window functions
    df_with_time = enriched_df.withColumn("txn_ts_seconds", F.col("txn_timestamp").cast("long"))
    
    # Rule 1 flag
    amount_usd_large = F.col("amount_usd") > aml_threshold
    
    # Rule 2 flag: Structuring window spec
    w_structuring = (
        Window.partitionBy("user_id")
        .orderBy("txn_ts_seconds")
        .rangeBetween(-structuring_window_hours * 3600, 0)
    )
    
    sub_10k_count = F.sum(F.when(F.col("amount_usd") < aml_threshold, 1).otherwise(0)).over(w_structuring)
    sub_10k_sum = F.sum(F.when(F.col("amount_usd") < aml_threshold, F.col("amount_usd")).otherwise(Decimal("0.00"))).over(w_structuring)
    
    structuring_flag = (F.col("amount_usd") < aml_threshold) & (sub_10k_count >= structuring_min_count) & (sub_10k_sum > aml_threshold)
    
    # Rule 3 flag
    high_risk_country_flag = F.col("source_country").isin(high_risk_countries) | F.col("dest_country").isin(high_risk_countries)
    
    # Rule 4: Unusual patterns
    # - Same merchant within 5 minutes
    w_5m_merchant = (
        Window.partitionBy("user_id", "merchant_id")
        .orderBy("txn_ts_seconds")
        .rangeBetween(-300, 0)
    )
    same_merchant_5m_count = F.count("txn_id").over(w_5m_merchant)
    unusual_merchant_flag = same_merchant_5m_count >= 2
    
    # - Same amount repeated 3+ times in 24 hours
    w_24h_amount = (
        Window.partitionBy("user_id", "amount_usd")
        .orderBy("txn_ts_seconds")
        .rangeBetween(-86400, 0)
    )
    same_amount_24h_count = F.count("txn_id").over(w_24h_amount)
    unusual_amount_flag = same_amount_24h_count >= 3
    
    unusual_pattern_flag = unusual_merchant_flag | unusual_amount_flag
    
    # Triggered rules array builder
    rules_triggered_raw = F.array(
        F.when(amount_usd_large, F.lit("RULE_1_LARGE_TXN")).otherwise(F.lit(None)),
        F.when(structuring_flag, F.lit("RULE_2_STRUCTURING")).otherwise(F.lit(None)),
        F.when(high_risk_country_flag, F.lit("RULE_3_HIGH_RISK_COUNTRY")).otherwise(F.lit(None)),
        F.when(unusual_pattern_flag, F.lit("RULE_4_UNUSUAL_PATTERN")).otherwise(F.lit(None))
    )
    
    # Add temporary raw rules column to filter nulls
    df_raw = df_with_time.withColumn("rules_triggered_raw", rules_triggered_raw)
    
    # Filter NULL elements out of the array
    df_filtered = df_raw.withColumn("triggered_rules", F.expr("filter(rules_triggered_raw, x -> x is not null)"))
    
    # Assign alert severity and alert type
    alert_severity = (
        F.when(F.array_contains(F.col("triggered_rules"), "RULE_1_LARGE_TXN") & F.array_contains(F.col("triggered_rules"), "RULE_3_HIGH_RISK_COUNTRY"), "critical")
        .when(F.array_contains(F.col("triggered_rules"), "RULE_1_LARGE_TXN"), "high")
        .when(F.array_contains(F.col("triggered_rules"), "RULE_2_STRUCTURING"), "high")
        .when(F.array_contains(F.col("triggered_rules"), "RULE_3_HIGH_RISK_COUNTRY"), "medium")
        .when(F.array_contains(F.col("triggered_rules"), "RULE_4_UNUSUAL_PATTERN"), "medium")
        .otherwise("medium")
    )
    
    alert_type = (
        F.when(F.array_contains(F.col("triggered_rules"), "RULE_1_LARGE_TXN"), "large_transaction")
        .when(F.array_contains(F.col("triggered_rules"), "RULE_2_STRUCTURING"), "structuring")
        .when(F.array_contains(F.col("triggered_rules"), "RULE_3_HIGH_RISK_COUNTRY"), "high_risk_country")
        .when(F.array_contains(F.col("triggered_rules"), "RULE_4_UNUSUAL_PATTERN"), "unusual_pattern")
        .otherwise(F.lit(None))
    )
    
    report_df = (
        df_filtered
        .withColumn("alert_severity", alert_severity)
        .withColumn("alert_type", alert_type)
        .filter(F.size(F.col("triggered_rules")) > 0)
        .drop("txn_ts_seconds", "rules_triggered_raw")
    )
    
    return report_df

def generate_reconciliation_report(enriched_df: DataFrame) -> DataFrame:
    """Generates the daily reconciliation report grouped by txn_date."""
    recon_df = (
        enriched_df.groupBy("txn_date")
        .agg(
            # Status counts
            F.coalesce(F.sum(F.when(F.col("status") == "completed", 1).otherwise(0)), F.lit(0)).alias("completed_count"),
            F.coalesce(F.sum(F.when(F.col("status") == "failed", 1).otherwise(0)), F.lit(0)).alias("failed_count"),
            F.coalesce(F.sum(F.when(F.col("status") == "pending", 1).otherwise(0)), F.lit(0)).alias("pending_count"),
            F.coalesce(F.sum(F.when(F.col("status") == "reversed", 1).otherwise(0)), F.lit(0)).alias("reversed_count"),
            # Total volume in USD
            F.coalesce(F.sum("amount_usd"), F.lit(Decimal("0.00"))).cast(DecimalType(18, 2)).alias("total_volume_usd"),
            # Dynamic Currency map volumes
            F.create_map(
                F.lit("USD"), F.coalesce(F.sum(F.when(F.col("currency") == "USD", F.col("amount"))), F.lit(Decimal("0.00"))).cast(DecimalType(18, 2)),
                F.lit("EUR"), F.coalesce(F.sum(F.when(F.col("currency") == "EUR", F.col("amount"))), F.lit(Decimal("0.00"))).cast(DecimalType(18, 2)),
                F.lit("GBP"), F.coalesce(F.sum(F.when(F.col("currency") == "GBP", F.col("amount"))), F.lit(Decimal("0.00"))).cast(DecimalType(18, 2)),
                F.lit("CAD"), F.coalesce(F.sum(F.when(F.col("currency") == "CAD", F.col("amount"))), F.lit(Decimal("0.00"))).cast(DecimalType(18, 2))
            ).alias("currency_volumes"),
            # Failure reasons map
            F.create_map(
                F.lit("insufficient_funds"), F.coalesce(F.sum(F.when((F.col("status") == "failed") & (F.col("failure_reason") == "insufficient_funds"), 1)), F.lit(0)),
                F.lit("risk_blocked"), F.coalesce(F.sum(F.when((F.col("status") == "failed") & (F.col("failure_reason") == "risk_blocked"), 1)), F.lit(0)),
                F.lit("invalid_card"), F.coalesce(F.sum(F.when((F.col("status") == "failed") & (F.col("failure_reason") == "invalid_card"), 1)), F.lit(0))
            ).alias("failure_reasons"),
            F.count("txn_id").alias("records_processed")
        )
    )
    return recon_df

def consolidate_dq_metrics(spark: SparkSession, output_base_path: str) -> DataFrame:
    """Reads all stage-specific DQ reports from output_base_path/data_quality/* and merges them."""
    dq_glob = os.path.join(output_base_path, "data_quality", "*_dq_report")
    try:
        consolidated_df = spark.read.parquet(dq_glob)
        return consolidated_df
    except Exception as e:
        logger.warning(f"Could not read glob {dq_glob}. Fallback to individual paths. Error: {e}")
        # Manual fallback to stage paths
        dfs = []
        for i in range(1, 6):
            stage_path = os.path.join(output_base_path, "data_quality", f"stage{i}_dq_report")
            if os.path.exists(stage_path):
                try:
                    dfs.append(spark.read.parquet(stage_path))
                except Exception as ex:
                    logger.warning(f"Error loading {stage_path}: {ex}")
        if dfs:
            # Union all
            res_df = dfs[0]
            for df in dfs[1:]:
                res_df = res_df.union(df)
            return res_df
        else:
            # Return empty schema-compliant DataFrame
            schema = StructType([
                StructField("check_name", StringType(), False),
                StructField("source_table", StringType(), False),
                StructField("records_checked", LongType(), False),
                StructField("records_failed", LongType(), False),
                StructField("pass_rate", DoubleType(), False),
                StructField("threshold", DoubleType(), False),
                StructField("status", StringType(), False),
                StructField("run_timestamp", TimestampType(), False)
            ])
            return spark.createDataFrame([], schema)

def write_dq_summary_csv(dq_df: DataFrame, csv_output_path: str) -> None:
    """Writes a human-readable summary of data quality metrics to CSV."""
    rows = dq_df.select("check_name", "source_table", "records_checked", "records_failed", "pass_rate", "threshold", "status").collect()
    
    # Check if the path is an S3 URI
    if csv_output_path.startswith("s3://") or csv_output_path.startswith("s3a://"):
        import urllib.parse
        import io
        import boto3
        
        # Normalize to s3:// prefix
        clean_path = csv_output_path.replace("s3a://", "s3://")
        parsed = urllib.parse.urlparse(clean_path)
        bucket = parsed.netloc
        key = parsed.path.lstrip("/")
        
        # Write to memory buffer
        csv_buffer = io.StringIO()
        writer = csv.writer(csv_buffer)
        writer.writerow(["check_name", "source_table", "records_checked", "records_failed", "pass_rate", "threshold", "status"])
        for r in rows:
            writer.writerow([
                r["check_name"],
                r["source_table"],
                r["records_checked"],
                r["records_failed"],
                f"{r['pass_rate']:.4f}",
                f"{r['threshold']:.4f}",
                r["status"]
            ])
            
        # Upload to S3
        s3 = boto3.client("s3")
        s3.put_object(Bucket=bucket, Key=key, Body=csv_buffer.getvalue())
    else:
        os.makedirs(os.path.dirname(csv_output_path), exist_ok=True)
        with open(csv_output_path, mode="w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["check_name", "source_table", "records_checked", "records_failed", "pass_rate", "threshold", "status"])
            for r in rows:
                writer.writerow([
                    r["check_name"],
                    r["source_table"],
                    r["records_checked"],
                    r["records_failed"],
                    f"{r['pass_rate']:.4f}",
                    f"{r['threshold']:.4f}",
                    r["status"]
                ])

def run_stage_6(spark: SparkSession, input_path: str, output_path: str, config: dict) -> None:
    """Stage 6: Outputs compliance reporting, reconciliation, and DQ consolidation.
    
    Reads from input_path (Stage 3 enriched_transactions output).
    """
    logger.info(f"Starting Stage 6 Compliance and Outputs. Input: {input_path}")
    
    # 1. Read input dataset
    try:
        enriched_df = spark.read.parquet(input_path)
    except Exception as e:
        logger.error(f"Failed to read enriched transactions from {input_path}: {e}")
        raise
        
    # Initialize DQ
    dq_engine = DataQualityEngine(spark)
    
    # 2. Generate Compliance Reports
    aml_df = generate_aml_report(enriched_df, config)
    recon_df = generate_reconciliation_report(enriched_df)
    
    # DQ validation on compliance outputs
    dq_engine.add_result(
        check_name="aml_report_not_empty",
        source_table="aml_suspicious_activity",
        records_checked=1,
        records_failed=1 if aml_df.count() == 0 else 0,
        threshold=1.0,
        is_warning=True
    )
    
    dq_engine.add_result(
        check_name="recon_report_date_validity",
        source_table="daily_reconciliation",
        records_checked=recon_df.count(),
        records_failed=recon_df.filter(F.col("txn_date").isNull()).count(),
        threshold=1.0
    )
    
    # 3. Write outputs
    aml_out_path = os.path.join(output_path, "compliance", "aml_suspicious_activity")
    recon_out_path = os.path.join(output_path, "compliance", "daily_reconciliation")
    
    logger.info(f"Writing AML report to: {aml_out_path}")
    # Write partitioned by txn_date
    (
        aml_df.coalesce(4)
        .write.mode("overwrite")
        .partitionBy("txn_date")
        .parquet(aml_out_path)
    )
    
    logger.info(f"Writing reconciliation report to: {recon_out_path}")
    # Write partitioned by txn_date
    (
        recon_df.coalesce(4)
        .write.mode("overwrite")
        .partitionBy("txn_date")
        .parquet(recon_out_path)
    )
    
    # 4. Consolidate DQ reports
    # Before reading, write stage6's own report to stage6_dq_report so it can be consolidated
    dq_engine.write_report(output_path, stage_name="stage6")
    
    logger.info("Consolidating data quality metrics from all stages...")
    consolidated_dq_df = consolidate_dq_metrics(spark, output_path)
    
    # Write Parquet consolidated DQ
    dq_parquet_path = os.path.join(output_path, "compliance", "data_quality_metrics")
    logger.info(f"Writing consolidated DQ metrics to: {dq_parquet_path}")
    (
        consolidated_dq_df.coalesce(1)
        .write.mode("overwrite")
        .parquet(dq_parquet_path)
    )
    
    # Write human-readable CSV summary
    dq_csv_path = os.path.join(output_path, "compliance", "data_quality_summary.csv")
    logger.info(f"Writing human-readable DQ summary to: {dq_csv_path}")
    write_dq_summary_csv(consolidated_dq_df, dq_csv_path)
    
    logger.info("Stage 6 Compliance and Outputs completed successfully.")
