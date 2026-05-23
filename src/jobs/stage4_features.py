import os
import logging
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from src.lib.feature_engine import (
    compute_velocity_features,
    compute_behavioral_features,
    compute_risk_indicators
)
from src.lib.data_quality import DataQualityEngine

logger = logging.getLogger(__name__)

def join_path(base: str, *parts: str) -> str:
    """Helper to join paths and normalize separators for cross-platform/S3 support."""
    joined = os.path.join(base, *parts)
    return joined.replace("\\", "/")

def run_stage_4(spark: SparkSession, input_path: str, output_path: str, config: dict) -> None:
    """Executes Stage 4 Feature Engineering Pipeline:
    
    1. Reads enriched transactions from input_path (staged_path)/enriched_transactions
    2. Caches and partitions by user_id for optimization
    3. Chains feature calculations (velocity, behavioral, risk)
    4. Writes final featured transactions to output_path/enriched_transactions
    5. Writes DQ report for Stage 4
    """
    logger.info(f"Starting Stage 4 Feature Engineering. Input: {input_path}, Output: {output_path}")
    
    # 1. Load enriched transactions
    enriched_in_path = join_path(input_path, "enriched_transactions")
    enriched_df = spark.read.parquet(enriched_in_path)
    
    # Optimization: Cache and repartition by user_id since windows partition by user_id
    enriched_df = enriched_df.repartition("user_id").cache()
    total_txns = enriched_df.count()
    
    # 2. Compute features
    featured_df = compute_velocity_features(enriched_df, config)
    featured_df = compute_behavioral_features(featured_df, config)
    featured_df = compute_risk_indicators(featured_df, config)
    
    # Cache final dataframe to perform DQ checks and write efficiently
    featured_df = featured_df.cache()
    
    # 3. Data Quality Engine checks
    dq_engine = DataQualityEngine(spark)
    featured_count = featured_df.count()
    
    # Row count verification
    count_mismatch = abs(total_txns - featured_count)
    dq_engine.add_result(
        "row_count_match",
        "featured_transactions",
        total_txns,
        count_mismatch,
        0.0,
        is_warning=False
    )
    
    # Null checks on key features
    null_velocity_count = featured_df.filter(F.col("txn_count_1h").isNull()).count()
    dq_engine.add_result(
        "null_velocity_features",
        "featured_transactions",
        featured_count,
        null_velocity_count,
        0.0,
        is_warning=False
    )
    
    # 4. Write output partitioned by txn_date and source_country
    final_out_path = join_path(output_path, "enriched_transactions")
    
    # Coalesce to avoid small files and write
    num_partitions = config.get("spark", {}).get("shuffle_partitions", 4)
    featured_df.coalesce(num_partitions).write.mode("overwrite").partitionBy("txn_date", "source_country").parquet(final_out_path)
    
    # 5. Write DQ report
    dq_engine.write_report(output_path, stage_name="stage4")
    
    logger.info("Stage 4 Feature Engineering completed successfully.")
