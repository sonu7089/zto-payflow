import logging
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

logger = logging.getLogger(__name__)

def compute_velocity_features(df: DataFrame, config: dict) -> DataFrame:
    """Computes velocity features for transactions over various rolling windows.
    
    Args:
        df: Enriched transaction DataFrame.
        config: Configuration dictionary.
        
    Returns:
        DataFrame with velocity features added.
    """
    logger.info("Computing velocity features.")
    vel_cfg = config.get("features", {}).get("velocity", {})
    w1h = vel_cfg.get("window_1h_seconds", 3600)
    w24h = vel_cfg.get("window_24h_seconds", 86400)
    w7d = vel_cfg.get("window_7d_seconds", 604800)

    # Convert txn_timestamp to unix timestamp in seconds for range window if not present
    if "txn_ts_seconds" not in df.columns:
        df = df.withColumn("txn_ts_seconds", F.unix_timestamp("txn_timestamp"))

    # Define windows partitioned by user_id
    window_1h = (
        Window.partitionBy("user_id")
        .orderBy("txn_ts_seconds")
        .rangeBetween(-w1h, 0)
    )
    window_24h = (
        Window.partitionBy("user_id")
        .orderBy("txn_ts_seconds")
        .rangeBetween(-w24h, 0)
    )
    window_7d = (
        Window.partitionBy("user_id")
        .orderBy("txn_ts_seconds")
        .rangeBetween(-w7d, 0)
    )

    df = df.withColumn("txn_count_1h", F.count("txn_id").over(window_1h))
    df = df.withColumn("txn_count_24h", F.count("txn_id").over(window_24h))
    df = df.withColumn("txn_count_7d", F.count("txn_id").over(window_7d))

    df = df.withColumn("txn_amount_1h", F.sum("amount_usd").over(window_1h))
    df = df.withColumn("txn_amount_24h", F.sum("amount_usd").over(window_24h))

    df = df.withColumn("unique_merchants_24h", F.size(F.collect_set("merchant_id").over(window_24h)))
    df = df.withColumn("unique_countries_24h", F.size(F.collect_set("dest_country").over(window_24h)))
    df = df.withColumn("unique_devices_7d", F.size(F.collect_set("device_id").over(window_7d)))

    return df

def compute_behavioral_features(df: DataFrame, config: dict) -> DataFrame:
    """Computes behavioral pattern features for transactions.
    
    Args:
        df: Enriched transaction DataFrame.
        config: Configuration dictionary.
        
    Returns:
        DataFrame with behavioral features added.
    """
    logger.info("Computing behavioral features.")
    vel_cfg = config.get("features", {}).get("velocity", {})
    w30d = vel_cfg.get("window_30d_seconds", 2592000)

    # Convert txn_timestamp to unix timestamp in seconds for range window if not present
    if "txn_ts_seconds" not in df.columns:
        df = df.withColumn("txn_ts_seconds", F.unix_timestamp("txn_timestamp"))

    # 1. is_new_merchant (first ever txn with this merchant_id)
    window_user_merchant = Window.partitionBy("user_id", "merchant_id").orderBy("txn_timestamp")
    df = df.withColumn("is_new_merchant", F.row_number().over(window_user_merchant) == 1)

    # 2. is_new_device (first ever txn from this device_id)
    window_user_device = Window.partitionBy("user_id", "device_id").orderBy("txn_timestamp")
    df = df.withColumn("is_new_device", F.row_number().over(window_user_device) == 1)

    # 3. is_new_country (first ever txn to this dest_country)
    window_user_country = Window.partitionBy("user_id", "dest_country").orderBy("txn_timestamp")
    df = df.withColumn("is_new_country", F.row_number().over(window_user_country) == 1)

    # 4. time_since_last_txn (seconds since user's previous transaction)
    window_user = Window.partitionBy("user_id").orderBy("txn_timestamp")
    prev_ts = F.lag("txn_timestamp").over(window_user)
    df = df.withColumn("time_since_last_txn", F.col("txn_timestamp").cast("long") - prev_ts.cast("long"))

    # 5. amount_vs_avg_30d (amount_usd / avg(amount_usd) over prior 30d window)
    window_30d_prior = (
        Window.partitionBy("user_id")
        .orderBy("txn_ts_seconds")
        .rangeBetween(-w30d, -1)
    )
    avg_30d = F.avg("amount_usd").over(window_30d_prior)
    df = df.withColumn("amount_vs_avg_30d", F.col("amount_usd") / avg_30d)

    # 6. is_round_amount (ensure it exists)
    if "is_round_amount" not in df.columns and "amount" in df.columns:
        from decimal import Decimal
        df = df.withColumn(
            "is_round_amount",
            F.col("amount").cast("decimal(18,2)").isin([Decimal("100.00"), Decimal("500.00"), Decimal("1000.00"), Decimal("5000.00"), Decimal("10000.00")])
        )

    return df

def compute_risk_indicators(df: DataFrame, config: dict) -> DataFrame:
    """Computes risk indicator features.
    
    Args:
        df: Enriched transaction DataFrame.
        config: Configuration dictionary.
        
    Returns:
        DataFrame with risk features added.
    """
    logger.info("Computing risk indicators.")
    risk_cfg = config.get("features", {}).get("risk_indicators", {})
    high_risk_mcc_codes = risk_cfg.get("high_risk_mcc_codes", ['6012', '6051', '5999', '7995'])

    # 1. merchant_risk_score: Map: low=1, medium=2, high=3, critical=4
    df = df.withColumn(
        "merchant_risk_score",
        F.when(F.lower(F.col("merchant_risk_category")) == "low", 1)
        .when(F.lower(F.col("merchant_risk_category")) == "medium", 2)
        .when(F.lower(F.col("merchant_risk_category")) == "high", 3)
        .when(F.lower(F.col("merchant_risk_category")) == "critical", 4)
        .otherwise(None)
    )

    # 2. cross_border_flag
    if "cross_border_flag" not in df.columns and "source_country" in df.columns and "dest_country" in df.columns:
        df = df.withColumn("cross_border_flag", F.col("source_country") != F.col("dest_country"))

    # 3. high_risk_mcc (mcc_code IN high_risk_mcc_codes)
    df = df.withColumn("high_risk_mcc", F.coalesce(F.col("mcc_code").isin(high_risk_mcc_codes), F.lit(False)))

    return df
