import os
import logging
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from src.lib.schemas import (
    TRANSACTION_SCHEMA,
    MERCHANT_SCHEMA,
    USER_SCHEMA,
    DEVICE_SCHEMA,
    FRAUD_LABEL_SCHEMA,
    EXCHANGE_RATE_SCHEMA
)
from src.lib.data_quality import (
    DataQualityEngine,
    null_check,
    uniqueness_check,
    range_check,
    referential_integrity_check,
    detect_potential_duplicates
)

logger = logging.getLogger(__name__)

def join_path(base: str, *parts: str) -> str:
    """Helper to join paths and normalize separators for cross-platform/S3 support."""
    joined = os.path.join(base, *parts)
    return joined.replace("\\", "/")

def ingest_transactions(spark: SparkSession, base_path: str) -> DataFrame:
    """Reads daily-partitioned JSON transactions recursively, extracts the partition date, and flattens payment methods.
    
    Args:
        spark: The SparkSession.
        base_path: Base directory containing transaction partitions.
        
    Returns:
        DataFrame: Enforced transaction records with flattened columns.
    """
    # Use recursiveFileLookup to read all JSON files under transactions directory
    df = (spark.read
          .schema(TRANSACTION_SCHEMA)
          .option("recursiveFileLookup", "true")
          .json(base_path))
          
    # Extract txn_date from the parent directory of input_file_name()
    date_from_path = F.regexp_extract(F.input_file_name(), r'([^/\\]+)[/\\][^/\\]+$', 1)
    df = df.withColumn(
        "txn_date",
        F.when(
            date_from_path.rlike(r'^\d{4}-\d{2}-\d{2}$'),
            date_from_path
        ).otherwise(F.date_format(F.col("txn_timestamp"), "yyyy-MM-dd"))
    )
    
    # Flatten payment_method struct
    df = (df
          .withColumn("payment_method_type", F.col("payment_method.type"))
          .withColumn("payment_method_card_brand", F.col("payment_method.card_brand"))
          .withColumn("payment_method_card_last4", F.col("payment_method.card_last4"))
          .withColumn("payment_method_bank_code", F.col("payment_method.bank_code"))
          .drop("payment_method"))
          
    return df

def ingest_merchants(spark: SparkSession, path: str) -> DataFrame:
    """Reads CSV merchants with SCD2 versioning and parses timestamps/booleans."""
    return (spark.read
            .schema(MERCHANT_SCHEMA)
            .option("header", "true")
            .option("nullValue", "")
            .option("emptyValue", "")
            .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss'Z'")
            .option("dateFormat", "yyyy-MM-dd")
            .option("ignoreLeadingWhiteSpace", "true")
            .option("ignoreTrailingWhiteSpace", "true")
            .csv(path))

def ingest_users(spark: SparkSession, path: str) -> DataFrame:
    """Reads JSONL users with SCD2 versioning."""
    return (spark.read
            .schema(USER_SCHEMA)
            .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss'Z'")
            .option("dateFormat", "yyyy-MM-dd")
            .json(path))

def ingest_devices(spark: SparkSession, path: str) -> DataFrame:
    """Reads JSON device fingerprints."""
    return (spark.read
            .schema(DEVICE_SCHEMA)
            .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss'Z'")
            .json(path))

def ingest_fraud_labels(spark: SparkSession, path: str) -> DataFrame:
    """Reads CSV fraud labels and parses label dates."""
    return (spark.read
            .schema(FRAUD_LABEL_SCHEMA)
            .option("header", "true")
            .option("nullValue", "")
            .option("emptyValue", "")
            .option("dateFormat", "yyyy-MM-dd")
            .option("ignoreLeadingWhiteSpace", "true")
            .option("ignoreTrailingWhiteSpace", "true")
            .csv(path))

def ingest_exchange_rates(spark: SparkSession, path: str) -> DataFrame:
    """Reads CSV exchange rates."""
    return (spark.read
            .schema(EXCHANGE_RATE_SCHEMA)
            .option("header", "true")
            .option("nullValue", "")
            .option("emptyValue", "")
            .option("dateFormat", "yyyy-MM-dd")
            .option("ignoreLeadingWhiteSpace", "true")
            .option("ignoreTrailingWhiteSpace", "true")
            .csv(path))

def run_stage_1(spark: SparkSession, input_path: str, output_path: str, config: dict) -> None:
    """Executes Stage 1 pipeline: ingesting, running DQ checks, quarantining, and writing to staged Parquet."""
    logger.info(f"Starting Stage 1 Ingestion. Input: {input_path}, Output: {output_path}")
    
    # 1. Read data sources
    txns_raw = ingest_transactions(spark, join_path(input_path, "transactions"))
    merchants = ingest_merchants(spark, join_path(input_path, "merchants", "merchants.csv"))
    users = ingest_users(spark, join_path(input_path, "users", "users.json"))
    devices = ingest_devices(spark, join_path(input_path, "device_fingerprints", "devices.json"))
    fraud_labels = ingest_fraud_labels(spark, join_path(input_path, "fraud_labels", "fraud_labels.csv"))
    exchange_rates = ingest_exchange_rates(spark, join_path(input_path, "exchange_rates", "exchange_rates.csv"))
    
    # Cache dataframes that are read or referenced multiple times
    txns_raw = txns_raw.cache()
    merchants = merchants.cache()
    users = users.cache()
    exchange_rates = exchange_rates.cache()
    
    dq_engine = DataQualityEngine(spark)
    
    # 2. Run DQ Checks on Raw Transactions
    txns_count = txns_raw.count()
    
    # Null checks
    null_counts = null_check(txns_raw, ["txn_id", "user_id"])
    dq_engine.add_result("null_txn_id", "transactions", txns_count, null_counts["txn_id"], 1.0)
    dq_engine.add_result("null_user_id", "transactions", txns_count, null_counts["user_id"], 1.0)
    
    # Currency checks (Valid: non-null matching 3 uppercase letters)
    invalid_currency_count = txns_raw.filter(
        F.col("currency").isNull() | (~F.col("currency").rlike("^[A-Z]{3}$"))
    ).count()
    dq_engine.add_result("invalid_currency", "transactions", txns_count, invalid_currency_count, 1.0)
    
    # Uniqueness checks on txn_id
    duplicate_txn_count = uniqueness_check(txns_raw, ["txn_id"])
    dq_engine.add_result("duplicate_txn_id", "transactions", txns_count, duplicate_txn_count, 1.0)
    
    # Amount zero checks (Warning)
    zero_amount_count = txns_raw.filter(F.col("amount") == 0).count()
    dq_engine.add_result("amount_not_zero", "transactions", txns_count, zero_amount_count, 1.0, is_warning=True)
    
    # 3. Perform Transactions Quarantining & Deduplication
    null_keys_df = txns_raw.filter(F.col("txn_id").isNull() | F.col("user_id").isNull())
    txns_after_null = txns_raw.filter(F.col("txn_id").isNotNull() & F.col("user_id").isNotNull())
    
    invalid_currency_df = txns_after_null.filter(
        F.col("currency").isNull() | (~F.col("currency").rlike("^[A-Z]{3}$"))
    )
    txns_after_currency = txns_after_null.filter(
        F.col("currency").isNotNull() & F.col("currency").rlike("^[A-Z]{3}$")
    )
    
    # Dedup clean records, routing duplicates to quarantine
    window_spec = Window.partitionBy("txn_id").orderBy("txn_timestamp")
    txns_with_rn = txns_after_currency.withColumn("rn", F.row_number().over(window_spec))
    clean_txns = txns_with_rn.filter(F.col("rn") == 1).drop("rn")
    duplicate_txns_df = txns_with_rn.filter(F.col("rn") > 1).drop("rn")
    
    # Flag potential duplicates
    clean_txns = detect_potential_duplicates(clean_txns)
    clean_txns = clean_txns.cache()
    
    # Referential integrity checks (on clean transactions)
    clean_txns_count = clean_txns.count()
    orphan_merchant_count = referential_integrity_check(clean_txns, merchants, ["merchant_id"])
    dq_engine.add_result("orphan_merchant_id", "transactions", clean_txns_count, orphan_merchant_count, 1.0, is_warning=True)
    
    orphan_user_count = referential_integrity_check(clean_txns, users, ["user_id"])
    dq_engine.add_result("orphan_user_id", "transactions", clean_txns_count, orphan_user_count, 1.0, is_warning=True)
    
    # 4. DQ Checks on Other Sources
    # Users
    users_count = users.count()
    out_of_range_risk_score = range_check(users, "risk_score", 0, 1000)
    dq_engine.add_result("risk_score_range", "users", users_count, out_of_range_risk_score, 1.0, is_warning=True)
    
    # Exchange rates
    rates_count = exchange_rates.count()
    invalid_rate_hour = range_check(exchange_rates, "rate_hour", 0, 23)
    dq_engine.add_result("rate_hour_range", "exchange_rates", rates_count, invalid_rate_hour, 1.0)
    
    invalid_rate_val = exchange_rates.filter((F.col("exchange_rate").isNull()) | (F.col("exchange_rate") <= 0)).count()
    dq_engine.add_result("exchange_rate_gt_zero", "exchange_rates", rates_count, invalid_rate_val, 1.0)
    
    # 5. Filter Exchange Rates
    clean_rates = exchange_rates.filter(
        (F.col("rate_hour") >= 0) & (F.col("rate_hour") <= 23) &
        (F.col("exchange_rate") > 0) & (F.col("exchange_rate").isNotNull())
    )
    invalid_rates = exchange_rates.filter(
        (F.col("rate_hour") < 0) | (F.col("rate_hour") > 23) |
        (F.col("exchange_rate") <= 0) | (F.col("exchange_rate").isNull())
    )
    
    # 6. Write Staged Clean Outputs (mode: overwrite)
    clean_txns.write.mode("overwrite").partitionBy("txn_date").parquet(join_path(output_path, "transactions"))
    merchants.write.mode("overwrite").parquet(join_path(output_path, "merchants"))
    users.write.mode("overwrite").parquet(join_path(output_path, "users"))
    devices.write.mode("overwrite").parquet(join_path(output_path, "devices"))
    fraud_labels.write.mode("overwrite").parquet(join_path(output_path, "fraud_labels"))
    clean_rates.write.mode("overwrite").partitionBy("rate_date").parquet(join_path(output_path, "exchange_rates"))
    
    # 7. Write Quarantine Outputs (mode: append)
    quarantine_base_path = config["paths"]["quarantine"]
    if null_keys_df.count() > 0:
        null_keys_df.write.mode("append").parquet(join_path(quarantine_base_path, "null_keys"))
    if invalid_currency_df.count() > 0:
        invalid_currency_df.write.mode("append").parquet(join_path(quarantine_base_path, "invalid_currency"))
    if duplicate_txns_df.count() > 0:
        duplicate_txns_df.write.mode("append").parquet(join_path(quarantine_base_path, "duplicate_txns"))
    if invalid_rates.count() > 0:
        invalid_rates.write.mode("append").parquet(join_path(quarantine_base_path, "invalid_exchange_rates"))
        
    # 8. Write DQ Report
    dq_engine.write_report(config["paths"]["output"])
    
    logger.info("Stage 1 Ingestion completed successfully.")
