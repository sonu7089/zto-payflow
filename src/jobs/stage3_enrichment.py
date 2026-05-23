import os
import logging
from decimal import Decimal
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from src.lib.scd_handler import point_in_time_join
from src.lib.currency_converter import resolve_exchange_rate
from src.lib.data_quality import DataQualityEngine

logger = logging.getLogger(__name__)

def join_path(base: str, *parts: str) -> str:
    """Helper to join paths and normalize separators for cross-platform/S3 support."""
    joined = os.path.join(base, *parts)
    return joined.replace("\\", "/")

def compute_device_risk_score(device_df: DataFrame) -> DataFrame:
    """Calculate device_risk_score from device attributes:
    
    Score components (0-100 scale):
    - is_emulator = true    → +40 points
    - is_rooted = true      → +30 points
    - device_type = unknown → +15 points
    - len(user_ids) > 1     → +15 points  (shared device)
    """
    emulator_pts = F.when(F.col("is_emulator") == True, 40).otherwise(0)
    rooted_pts = F.when(F.col("is_rooted") == True, 30).otherwise(0)
    type_pts = F.when((F.col("device_type").isNull()) | (F.lower(F.col("device_type")) == "unknown"), 15).otherwise(0)
    
    user_ids_size = F.size(F.col("user_ids"))
    shared_pts = F.when((user_ids_size.isNotNull()) & (user_ids_size > 1), 15).otherwise(0)
    
    score_expr = emulator_pts + rooted_pts + type_pts + shared_pts
    
    return device_df.withColumn("device_risk_score", score_expr)

def enrich_transactions(spark: SparkSession, staged_path: str, dimensions_path: str) -> DataFrame:
    """Takes staged transactions and joins with all processed dimensions:
    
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
    """
    # 1. Load datasets
    txns = spark.read.parquet(join_path(staged_path, "transactions"))
    merchants = spark.read.parquet(join_path(dimensions_path, "merchants"))
    users = spark.read.parquet(join_path(dimensions_path, "users"))
    devices = spark.read.parquet(join_path(dimensions_path, "devices"))
    rates = spark.read.parquet(join_path(dimensions_path, "exchange_rates"))
    fraud_labels = spark.read.parquet(join_path(staged_path, "fraud_labels"))
    
    # 2. Point-in-time join with merchants
    enriched = point_in_time_join(
        fact_df=txns,
        dim_df=merchants,
        fact_time_col="txn_timestamp",
        dim_key_col="merchant_id",
        fact_key_col="merchant_id",
        dim_valid_from_col="valid_from",
        dim_valid_to_col="valid_to",
        select_dim_cols=["merchant_name", "mcc_code", "risk_category", "country", "is_verified"],
        prefix="mer_"
    )
    enriched = enriched \
        .withColumnRenamed("mer_merchant_name", "merchant_name") \
        .withColumnRenamed("mer_mcc_code", "mcc_code") \
        .withColumnRenamed("mer_risk_category", "merchant_risk_category") \
        .withColumnRenamed("mer_country", "merchant_country") \
        .withColumnRenamed("mer_is_verified", "is_verified")
        
    # 3. Point-in-time join with users
    enriched = point_in_time_join(
        fact_df=enriched,
        dim_df=users,
        fact_time_col="txn_timestamp",
        dim_key_col="user_id",
        fact_key_col="user_id",
        dim_valid_from_col="valid_from",
        dim_valid_to_col="valid_to",
        select_dim_cols=["kyc_level", "risk_score", "user_country", "account_status"],
        prefix="usr_"
    )
    enriched = enriched \
        .withColumnRenamed("usr_kyc_level", "user_kyc_level") \
        .withColumnRenamed("usr_risk_score", "user_risk_score") \
        .withColumnRenamed("usr_user_country", "user_country") \
        .withColumnRenamed("usr_account_status", "account_status")
        
    # 4. Left join with device fingerprints
    devices_prepared = compute_device_risk_score(devices)
    devices_prepared = devices_prepared.withColumn(
        "device_user_count",
        F.when(F.col("user_ids").isNotNull(), F.size(F.col("user_ids"))).otherwise(0)
    ).select(
        F.col("device_id").alias("_dev_temp_device_id"),
        F.col("device_type"),
        F.col("os"),
        F.col("is_emulator"),
        F.col("is_rooted"),
        F.col("device_user_count"),
        F.col("device_risk_score")
    )
    enriched = enriched.join(devices_prepared, enriched["device_id"] == devices_prepared["_dev_temp_device_id"], how="left")
    enriched = enriched.drop("_dev_temp_device_id")
    
    # 5. Apply currency conversion
    enriched = resolve_exchange_rate(
        txn_df=enriched,
        rates_df=rates,
        txn_timestamp_col="txn_timestamp",
        txn_currency_col="currency"
    )
    
    # 6. Left join with fraud labels
    fraud_prepared = fraud_labels.select(
        F.col("txn_id").alias("_fraud_temp_txn_id"),
        F.col("label").alias("fraud_label"),
        F.col("fraud_type"),
        F.col("label_source")
    )
    enriched = enriched.join(fraud_prepared, enriched["txn_id"] == fraud_prepared["_fraud_temp_txn_id"], how="left")
    enriched = enriched.drop("_fraud_temp_txn_id")
    
    # 7. Add derived columns
    enriched = enriched.withColumn("txn_date", F.to_date(F.col("txn_timestamp")))
    enriched = enriched.withColumn("txn_hour", F.hour(F.col("txn_timestamp")))
    enriched = enriched.withColumn("cross_border_flag", F.col("source_country") != F.col("dest_country"))
    enriched = enriched.withColumn(
        "is_round_amount",
        F.col("amount").cast("decimal(18,2)").isin([Decimal("100.00"), Decimal("500.00"), Decimal("1000.00"), Decimal("5000.00"), Decimal("10000.00")])
    )
    
    # 8. Add data quality flags
    has_dup_col = "is_potential_duplicate" in enriched.columns
    dup_expr = "case when is_potential_duplicate = true then 'potential_duplicate' else null end" if has_dup_col else "null"
    dq_flags_expr = F.expr(
        f"filter(array("
        f"{dup_expr}, "
        f"case when amount = 0 then 'zero_amount' else null end, "
        f"case when merchant_name is null then 'orphan_merchant' else null end, "
        f"case when user_kyc_level is null then 'orphan_user' else null end"
        f"), x -> x is not null)"
    )
    enriched = enriched.withColumn("dq_flags", dq_flags_expr)
    
    return enriched

def run_stage_3(spark: SparkSession, input_path: str, output_path: str, config: dict) -> None:
    """Executes Stage 3 Enrichment Pipeline:
    
    1. Reads staged data from input_path (staged_path) and dimensions from output_path/dimensions
    2. Performs transaction enrichment
    3. Writes intermediate enriched transactions to input_path/enriched_transactions
    4. Writes DQ report for Stage 3
    """
    logger.info(f"Starting Stage 3 Enrichment. Input (staged): {input_path}, Output: {output_path}")
    
    staged_path = input_path
    dimensions_path = join_path(output_path, "dimensions")
    
    enriched = enrich_transactions(spark, staged_path, dimensions_path)
    enriched = enriched.cache()
    
    # Perform DQ checks for report
    dq_engine = DataQualityEngine(spark)
    total_txns = enriched.count()
    
    orphan_merchants = enriched.filter(F.col("merchant_name").isNull()).count()
    dq_engine.add_result("missing_merchant_dim", "enriched_transactions", total_txns, orphan_merchants, 1.0, is_warning=True)
    
    orphan_users = enriched.filter(F.col("user_kyc_level").isNull()).count()
    dq_engine.add_result("missing_user_dim", "enriched_transactions", total_txns, orphan_users, 1.0, is_warning=True)
    
    missing_rates = enriched.filter(F.col("amount_usd").isNull()).count()
    dq_engine.add_result("missing_exchange_rate", "enriched_transactions", total_txns, missing_rates, 1.0, is_warning=False)
    
    # Write enriched transactions back to staged path
    enriched_out_path = join_path(staged_path, "enriched_transactions")
    enriched.write.mode("overwrite").parquet(enriched_out_path)
    
    # Write DQ report
    dq_engine.write_report(config["paths"]["output"], stage_name="stage3")
    
    logger.info("Stage 3 Enrichment completed successfully.")
