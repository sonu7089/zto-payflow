import os
import logging
from pyspark.sql import SparkSession, DataFrame
from src.lib.scd_handler import (
    check_scd2_overlaps,
    check_scd2_single_current,
    check_scd2_valid_range,
    check_scd2_monotonic_from
)
from src.lib.currency_converter import detect_anomalous_rates
from src.lib.data_quality import DataQualityEngine

logger = logging.getLogger(__name__)

def join_path(base: str, *parts: str) -> str:
    """Helper to join paths and normalize separators for cross-platform/S3 support."""
    joined = os.path.join(base, *parts)
    return joined.replace("\\", "/")

def run_stage_2(spark: SparkSession, input_path: str, output_path: str, config: dict) -> None:
    """Executes Stage 2 Dimension Processing:
    
    1. Reads staged dimensions from input_path (staged_path)
    2. Runs SCD2 integrity checks on merchants and users
    3. Identifies anomalous exchange rates
    4. Writes processed outputs to output_path/dimensions
    5. Writes DQ report for Stage 2
    """
    logger.info(f"Starting Stage 2 Dimension Processing. Input: {input_path}, Output: {output_path}")
    
    # 1. Load staged datasets
    merchants_path = join_path(input_path, "merchants")
    users_path = join_path(input_path, "users")
    devices_path = join_path(input_path, "devices")
    rates_path = join_path(input_path, "exchange_rates")
    
    merchants = spark.read.parquet(merchants_path)
    users = spark.read.parquet(users_path)
    devices = spark.read.parquet(devices_path)
    rates = spark.read.parquet(rates_path)
    
    merchants = merchants.cache()
    users = users.cache()
    rates = rates.cache()
    
    dq_engine = DataQualityEngine(spark)
    
    # 2. Validate SCD2 Integrity for Merchants
    m_count = merchants.count()
    m_distinct_entities = merchants.select("merchant_id").distinct().count()
    
    m_overlaps = check_scd2_overlaps(merchants, "merchant_id", "valid_from", "valid_to")
    dq_engine.add_result("scd2_overlaps", "merchants", m_count, m_overlaps, 1.0)
    
    m_single_current = check_scd2_single_current(merchants, "merchant_id", "is_current")
    dq_engine.add_result("scd2_single_current", "merchants", m_distinct_entities, m_single_current, 1.0)
    
    m_range = check_scd2_valid_range(merchants, "valid_from", "valid_to")
    dq_engine.add_result("scd2_valid_range", "merchants", m_count, m_range, 1.0)
    
    m_monotonic = check_scd2_monotonic_from(merchants, "merchant_id", "valid_from")
    dq_engine.add_result("scd2_monotonic_from", "merchants", m_count, m_monotonic, 1.0)
    
    # 3. Validate SCD2 Integrity for Users
    u_count = users.count()
    u_distinct_entities = users.select("user_id").distinct().count()
    
    u_overlaps = check_scd2_overlaps(users, "user_id", "valid_from", "valid_to")
    dq_engine.add_result("scd2_overlaps", "users", u_count, u_overlaps, 1.0)
    
    u_single_current = check_scd2_single_current(users, "user_id", "is_current")
    dq_engine.add_result("scd2_single_current", "users", u_distinct_entities, u_single_current, 1.0)
    
    u_range = check_scd2_valid_range(users, "valid_from", "valid_to")
    dq_engine.add_result("scd2_valid_range", "users", u_count, u_range, 1.0)
    
    u_monotonic = check_scd2_monotonic_from(users, "user_id", "valid_from")
    dq_engine.add_result("scd2_monotonic_from", "users", u_count, u_monotonic, 1.0)
    
    # 4. Detect anomalous exchange rates
    deviation_pct = config.get("features", {}).get("anomaly_detection", {}).get("exchange_rate_deviation_pct", 0.10)
    processed_rates = detect_anomalous_rates(rates, deviation_pct=deviation_pct)
    processed_rates = processed_rates.cache()
    
    # Report anomalies as a DQ warning
    rates_count = rates.count()
    anomalous_count = processed_rates.filter(processed_rates["is_anomalous"] == True).count()
    dq_engine.add_result("anomalous_exchange_rates", "exchange_rates", rates_count, anomalous_count, 1.0, is_warning=True)
    
    # 5. Write Processed Dimensions to output_path/dimensions/
    # (Write mode: overwrite)
    dim_out_path = join_path(output_path, "dimensions")
    
    merchants.write.mode("overwrite").parquet(join_path(dim_out_path, "merchants"))
    users.write.mode("overwrite").parquet(join_path(dim_out_path, "users"))
    devices.write.mode("overwrite").parquet(join_path(dim_out_path, "devices"))
    processed_rates.write.mode("overwrite").parquet(join_path(dim_out_path, "exchange_rates"))
    
    # 6. Write DQ Report for Stage 2
    dq_engine.write_report(config["paths"]["output"], stage_name="stage2")
    
    logger.info("Stage 2 Dimension Processing completed successfully.")
