import os
import logging
from typing import Dict
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from src.lib.data_quality import DataQualityEngine

logger = logging.getLogger(__name__)

def join_path(base: str, *parts: str) -> str:
    """Helper to join paths and normalize separators for cross-platform/S3 support."""
    joined = os.path.join(base, *parts)
    return joined.replace("\\", "/")

def compute_user_daily_aggregates(enriched_df: DataFrame) -> DataFrame:
    """Computes daily aggregates per user.
    
    Metrics compiled:
    - Base: total_txn_count, total_amount_usd, avg_amount_usd
    - PIVOT/conditional by type: payment_count/amount_usd, refund_count/amount_usd,
      chargeback_count/amount_usd, transfer_count/amount_usd
    - By channel: mobile_app_count/amount_usd, web_count/amount_usd,
      api_count/amount_usd, pos_count/amount_usd
    - Unique counts: unique_merchants, unique_devices, unique_countries
    - Rates: success_rate, failure_rate
    - Fraud: labeled_txn_count, fraud_count, fraud_rate
    """
    logger.info("Computing user daily aggregates.")
    
    # Perform conditional aggregations in a single pass
    agg_df = (
        enriched_df
        .groupBy("user_id", F.col("txn_date").alias("agg_date"))
        .agg(
            F.count("txn_id").alias("total_txn_count"),
            F.sum("amount_usd").alias("total_amount_usd"),
            F.avg("amount_usd").alias("avg_amount_usd"),
            # Txn type breakdowns
            F.sum(F.when(F.col("txn_type") == "payment", 1).otherwise(0)).alias("payment_count"),
            F.sum(F.when(F.col("txn_type") == "payment", F.col("amount_usd")).otherwise(0.0)).alias("payment_amount_usd"),
            F.sum(F.when(F.col("txn_type") == "refund", 1).otherwise(0)).alias("refund_count"),
            F.sum(F.when(F.col("txn_type") == "refund", F.col("amount_usd")).otherwise(0.0)).alias("refund_amount_usd"),
            F.sum(F.when(F.col("txn_type") == "chargeback", 1).otherwise(0)).alias("chargeback_count"),
            F.sum(F.when(F.col("txn_type") == "chargeback", F.col("amount_usd")).otherwise(0.0)).alias("chargeback_amount_usd"),
            F.sum(F.when(F.col("txn_type") == "transfer", 1).otherwise(0)).alias("transfer_count"),
            F.sum(F.when(F.col("txn_type") == "transfer", F.col("amount_usd")).otherwise(0.0)).alias("transfer_amount_usd"),
            # Channel breakdowns
            F.sum(F.when(F.col("channel") == "mobile_app", 1).otherwise(0)).alias("mobile_app_count"),
            F.sum(F.when(F.col("channel") == "mobile_app", F.col("amount_usd")).otherwise(0.0)).alias("mobile_app_amount_usd"),
            F.sum(F.when(F.col("channel") == "web", 1).otherwise(0)).alias("web_count"),
            F.sum(F.when(F.col("channel") == "web", F.col("amount_usd")).otherwise(0.0)).alias("web_amount_usd"),
            F.sum(F.when(F.col("channel") == "api", 1).otherwise(0)).alias("api_count"),
            F.sum(F.when(F.col("channel") == "api", F.col("amount_usd")).otherwise(0.0)).alias("api_amount_usd"),
            F.sum(F.when(F.col("channel") == "pos", 1).otherwise(0)).alias("pos_count"),
            F.sum(F.when(F.col("channel") == "pos", F.col("amount_usd")).otherwise(0.0)).alias("pos_amount_usd"),
            # Unique counts
            F.countDistinct("merchant_id").alias("unique_merchants"),
            F.countDistinct("device_id").alias("unique_devices"),
            F.countDistinct("dest_country").alias("unique_countries"),
            # Success and Failure intermediates
            F.sum(F.when(F.col("status") == "completed", 1).otherwise(0)).alias("_completed_count"),
            F.sum(F.when(F.col("status") == "failed", 1).otherwise(0)).alias("_failed_count"),
            # Fraud metrics
            F.sum(F.when(F.col("fraud_label").isNotNull(), 1).otherwise(0)).alias("labeled_txn_count"),
            F.sum(F.when(F.col("fraud_label") == "fraud", 1).otherwise(0)).alias("fraud_count")
        )
    )
    
    # Calculate rates and drop temporary helpers
    agg_df = agg_df.withColumn(
        "success_rate",
        F.when(F.col("total_txn_count") > 0, F.col("_completed_count") / F.col("total_txn_count")).otherwise(0.0)
    ).withColumn(
        "failure_rate",
        F.when(F.col("total_txn_count") > 0, F.col("_failed_count") / F.col("total_txn_count")).otherwise(0.0)
    ).withColumn(
        "fraud_rate",
        F.when(F.col("labeled_txn_count") > 0, F.col("fraud_count") / F.col("labeled_txn_count")).otherwise(F.lit(None).cast("double"))
    ).drop("_completed_count", "_failed_count")
    
    # Cast all USD amount fields explicitly to DecimalType(18, 2)
    amount_cols = [
        "total_amount_usd", "avg_amount_usd",
        "payment_amount_usd", "refund_amount_usd", "chargeback_amount_usd", "transfer_amount_usd",
        "mobile_app_amount_usd", "web_amount_usd", "api_amount_usd", "pos_amount_usd"
    ]
    for col_name in amount_cols:
        agg_df = agg_df.withColumn(col_name, F.col(col_name).cast("decimal(18,2)"))
        
    return agg_df

def compute_merchant_daily_aggregates(enriched_df: DataFrame) -> DataFrame:
    """Computes daily aggregates per merchant with CUBE.
    
    Returns a DataFrame with multi-level rollups using CUBE:
    - GroupBy(merchant_id, agg_date) - per merchant per day
    - ROLLUP / subtotal additions (merchant subtotals, grand total)
    """
    logger.info("Computing merchant daily aggregates with CUBE.")
    
    prepared_df = enriched_df.withColumnRenamed("txn_date", "agg_date")
    
    # 1. Compute the top source country for all CUBE grouping combinations (since Spark < 3.4.0 doesn't have mode())
    country_counts = (
        prepared_df
        .cube("merchant_id", "agg_date", "source_country")
        .count()
        .filter(F.col("source_country").isNotNull())
    )
    
    w = Window.partitionBy("merchant_id", "agg_date").orderBy(F.desc("count"), F.asc("source_country"))
    
    top_countries = (
        country_counts
        .withColumn("rn", F.row_number().over(w))
        .filter(F.col("rn") == 1)
        .select("merchant_id", "agg_date", F.col("source_country").alias("top_source_country"))
    )

    # Perform aggregation with CUBE (excluding mode)
    agg_df = (
        prepared_df
        .cube("merchant_id", "agg_date")
        .agg(
            F.count("txn_id").alias("total_txn_count"),
            F.sum("amount_usd").alias("total_amount_usd"),
            F.avg("amount_usd").alias("avg_txn_size_usd"),
            F.percentile_approx("amount_usd", 0.5).alias("median_txn_size_usd"),
            F.countDistinct("user_id").alias("unique_users"),
            F.sum(F.when(F.col("txn_type") == "chargeback", 1).otherwise(0)).alias("chargeback_count"),
            F.sum(F.when(F.col("txn_type") == "refund", 1).otherwise(0)).alias("refund_count"),
            F.countDistinct("source_country").alias("unique_source_countries")
        )
    )
    
    # Null-safe join to enrich with the precomputed top_source_country
    agg_alias = agg_df.alias("a")
    top_alias = top_countries.alias("t")
    
    join_cond = (
        (F.col("a.merchant_id").eqNullSafe(F.col("t.merchant_id"))) &
        (F.col("a.agg_date").eqNullSafe(F.col("t.agg_date")))
    )
    
    agg_df = agg_alias.join(top_alias, join_cond, "left").select(
        "a.*",
        "t.top_source_country"
    )
    
    # Compute rates
    agg_df = agg_df.withColumn(
        "chargeback_rate",
        F.when(F.col("total_txn_count") > 0, F.col("chargeback_count") / F.col("total_txn_count")).otherwise(0.0)
    ).withColumn(
        "refund_rate",
        F.when(F.col("total_txn_count") > 0, F.col("refund_count") / F.col("total_txn_count")).otherwise(0.0)
    )
    
    # Cast monetary metrics to DecimalType(18, 2)
    money_cols = ["total_amount_usd", "avg_txn_size_usd", "median_txn_size_usd"]
    for col_name in money_cols:
        agg_df = agg_df.withColumn(col_name, F.col(col_name).cast("decimal(18,2)"))
        
    return agg_df

def build_fraud_analytics_dataset(enriched_df: DataFrame) -> DataFrame:
    """Builds the fraud analytics dataset by including labeled transactions
    and unlabeled transactions with a high anomaly score (> 50).
    
    Columns computed:
    - anomaly_score: weighted risk score
    - feature_vector: struct of all numeric features for downstream ML
    """
    logger.info("Building fraud analytics dataset.")
    
    # Compute composite anomaly score
    device_comp = F.coalesce(F.col("device_risk_score"), F.lit(0.0)) * 0.3
    merchant_comp = F.coalesce(F.col("merchant_risk_score"), F.lit(0.0)) * 25.0 * 0.2
    user_comp = (F.coalesce(F.col("user_risk_score"), F.lit(0.0)) / 10.0) * 0.2
    cross_border_comp = F.when(F.col("cross_border_flag") == True, 1.0).otherwise(0.0) * 20.0 * 0.15
    new_device_comp = F.when(F.col("is_new_device") == True, 1.0).otherwise(0.0) * 15.0 * 0.15
    
    df_with_score = enriched_df.withColumn(
        "anomaly_score",
        (device_comp + merchant_comp + user_comp + cross_border_comp + new_device_comp).cast("double")
    )
    
    # Compute feature_vector struct containing numeric features
    df_with_features = df_with_score.withColumn(
        "feature_vector",
        F.struct(
            F.coalesce(F.col("txn_count_1h"), F.lit(0)).alias("txn_count_1h"),
            F.coalesce(F.col("txn_count_24h"), F.lit(0)).alias("txn_count_24h"),
            F.coalesce(F.col("txn_count_7d"), F.lit(0)).alias("txn_count_7d"),
            F.coalesce(F.col("txn_amount_1h"), F.lit(0.0)).cast("double").alias("txn_amount_1h"),
            F.coalesce(F.col("txn_amount_24h"), F.lit(0.0)).cast("double").alias("txn_amount_24h"),
            F.coalesce(F.col("unique_merchants_24h"), F.lit(0)).alias("unique_merchants_24h"),
            F.coalesce(F.col("unique_countries_24h"), F.lit(0)).alias("unique_countries_24h"),
            F.coalesce(F.col("unique_devices_7d"), F.lit(0)).alias("unique_devices_7d"),
            F.coalesce(F.col("time_since_last_txn"), F.lit(-1)).alias("time_since_last_txn"),
            F.coalesce(F.col("amount_vs_avg_30d"), F.lit(0.0)).cast("double").alias("amount_vs_avg_30d"),
            F.coalesce(F.col("merchant_risk_score"), F.lit(0)).alias("merchant_risk_score"),
            F.coalesce(F.col("device_risk_score"), F.lit(0.0)).cast("double").alias("device_risk_score"),
            F.coalesce(F.col("user_risk_score"), F.lit(0)).alias("user_risk_score")
        )
    )
    
    # Filter: Include all labeled transactions, plus unlabeled transactions with anomaly_score > 50
    filtered_df = df_with_features.filter(
        F.col("fraud_label").isNotNull() | (F.col("anomaly_score") > 50.0)
    )
    
    return filtered_df

def run_stage_5(spark: SparkSession, input_path: str, output_path: str, config: dict) -> None:
    """Orchestrates Stage 5 Aggregations and Datasets.
    
    1. Reads featured/enriched transactions from input_path/enriched_transactions.
    2. Computes user daily aggregates and writes to output_path/user_daily_agg (partitioned by agg_date).
    3. Computes merchant daily aggregates and writes to output_path/merchant_daily_agg (partitioned by agg_date).
    4. Builds fraud analytics dataset and writes to output_path/fraud_analytics (partitioned by txn_date).
    5. Writes DQ report for Stage 5.
    """
    logger.info(f"Starting Stage 5 Aggregations. Input: {input_path}, Output: {output_path}")
    
    enriched_in_path = join_path(input_path, "enriched_transactions")
    enriched_df = spark.read.parquet(enriched_in_path)
    
    # Compute Aggregates
    user_agg_df = compute_user_daily_aggregates(enriched_df)
    merchant_agg_df = compute_merchant_daily_aggregates(enriched_df)
    fraud_df = build_fraud_analytics_dataset(enriched_df)
    
    # Optimize and write user daily aggregates
    user_agg_out = join_path(output_path, "user_daily_agg")
    user_agg_df.coalesce(4).write.mode("overwrite").partitionBy("agg_date").parquet(user_agg_out)
    
    # Optimize and write merchant daily aggregates
    merchant_agg_out = join_path(output_path, "merchant_daily_agg")
    merchant_agg_df.coalesce(4).write.mode("overwrite").partitionBy("agg_date").parquet(merchant_agg_out)
    
    # Optimize and write fraud analytics dataset
    fraud_out = join_path(output_path, "fraud_analytics")
    fraud_df.coalesce(4).write.mode("overwrite").partitionBy("txn_date").parquet(fraud_out)
    
    # DQ Metrics Report
    dq_engine = DataQualityEngine(spark)
    
    # Add record validation results
    dq_engine.add_result(
        "user_daily_agg_row_count",
        "user_daily_agg",
        user_agg_df.count(),
        0,
        0.0,
        is_warning=False
    )
    dq_engine.add_result(
        "merchant_daily_agg_row_count",
        "merchant_daily_agg",
        merchant_agg_df.count(),
        0,
        0.0,
        is_warning=False
    )
    dq_engine.add_result(
        "fraud_analytics_row_count",
        "fraud_analytics",
        fraud_df.count(),
        0,
        0.0,
        is_warning=False
    )
    
    dq_engine.write_report(output_path, stage_name="stage5")
    logger.info("Stage 5 Aggregations completed successfully.")
