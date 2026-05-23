from decimal import Decimal
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.functions import udf
from pyspark.sql.window import Window
from pyspark.sql.types import DecimalType, BooleanType

@udf(DecimalType(18, 2))
def normalize_to_usd(amount, exchange_rate, is_native_usd):
    """Custom UDF for currency normalization.
    
    - Handles NULL exchange rates gracefully
    - Preserves sign for refunds/chargebacks
    - Returns NULL if no rate available (flagged for DQ)
    """
    if is_native_usd:
        if amount is None:
            return None
        return Decimal(amount)
    if amount is None or exchange_rate is None:
        return None
    return Decimal(amount) * Decimal(exchange_rate)

def resolve_exchange_rate(
    txn_df: DataFrame,
    rates_df: DataFrame,
    txn_timestamp_col: str,
    txn_currency_col: str
) -> DataFrame:
    """For each transaction, find the exchange rate:
    
    1. PRIMARY: Hourly rate where rate_date = txn_date AND rate_hour <= txn_hour
       → Use the LATEST rate_hour that is <= transaction hour (floor lookup)
    2. FALLBACK: If no hourly match, use rate_hour=0 for that date (daily rate)
    3. LAST RESORT: If no rate for that date, use previous day's latest rate
    4. USD transactions: rate = 1.0 (no conversion needed)
    
    Returns DataFrame with added columns:
    - exchange_rate_used: the rate applied
    - amount_usd: amount * exchange_rate_used
    - rate_lookup_type: 'hourly' | 'daily_fallback' | 'previous_day' | 'native_usd'
    """
    # 1. Generate unique row ID and extract date/hour BEFORE join
    txn_df_prepared = txn_df \
        .withColumn("_row_id", F.monotonically_increasing_id()) \
        .withColumn("_txn_date_temp", F.to_date(F.col(txn_timestamp_col))) \
        .withColumn("_txn_hour_temp", F.hour(F.col(txn_timestamp_col)))
        
    # 2. Join rates
    join_cond = (
        (txn_df_prepared[txn_currency_col] == rates_df["from_currency"]) &
        (
            (rates_df["rate_date"] < txn_df_prepared["_txn_date_temp"]) |
            (
                (rates_df["rate_date"] == txn_df_prepared["_txn_date_temp"]) &
                (rates_df["rate_hour"] <= txn_df_prepared["_txn_hour_temp"])
            )
        )
    )
    
    # Broadcast rates for performance
    joined = txn_df_prepared.join(F.broadcast(rates_df), on=join_cond, how="left")
    
    # 3. Order candidates: latest rate_date, then latest rate_hour
    window_spec = Window.partitionBy("_row_id").orderBy(
        F.col("rate_date").desc(),
        F.col("rate_hour").desc()
    )
    
    ranked = joined.withColumn("_rn", F.row_number().over(window_spec))
    best_rates = ranked.filter(F.col("_rn") == 1)
    
    # 4. Classification logic
    exchange_rate_used = F.when(
        F.col(txn_currency_col) == "USD",
        F.lit(1.0).cast("decimal(10,6)")
    ).otherwise(F.col("exchange_rate"))
    
    rate_lookup_type = F.when(
        F.col(txn_currency_col) == "USD",
        F.lit("native_usd")
    ).when(
        F.col("exchange_rate").isNull(),
        F.lit(None).cast("string")
    ).when(
        (F.col("rate_date") == F.col("_txn_date_temp")) & (F.col("rate_hour") == F.col("_txn_hour_temp")),
        F.lit("hourly")
    ).when(
        (F.col("rate_date") == F.col("_txn_date_temp")) & (F.col("rate_hour") > 0),
        F.lit("hourly")
    ).when(
        (F.col("rate_date") == F.col("_txn_date_temp")) & (F.col("rate_hour") == 0),
        F.lit("daily_fallback")
    ).otherwise(
        F.lit("previous_day")
    )
    
    result = best_rates \
        .withColumn("exchange_rate_used", exchange_rate_used) \
        .withColumn("rate_lookup_type", rate_lookup_type)
        
    result = result.withColumn(
        "amount_usd",
        normalize_to_usd(F.col("amount"), F.col("exchange_rate_used"), F.col(txn_currency_col) == "USD")
    )
    
    # Select only original transaction columns plus the new resolved columns
    txn_cols = txn_df.columns
    result = result.select(txn_cols + ["exchange_rate_used", "rate_lookup_type", "amount_usd"])
    
    return result

def detect_anomalous_rates(rates_df: DataFrame, deviation_pct: float = 0.10) -> DataFrame:
    """Flag exchange rates with >deviation_pct deviation from previous day's rate
    for the same currency and hour.
    
    Uses window function:
      Window.partitionBy("from_currency").orderBy("rate_date", "rate_hour")
      lag("exchange_rate", 1) to get previous rate
      abs(current - previous) / previous > deviation_pct → anomalous
    """
    window_spec = Window.partitionBy("from_currency").orderBy("rate_date", "rate_hour")
    prev_rate = F.lag("exchange_rate", 1).over(window_spec)
    
    deviation = F.abs(F.col("exchange_rate") - prev_rate) / prev_rate
    
    rates_with_anomaly = rates_df.withColumn(
        "is_anomalous",
        F.when(prev_rate.isNotNull() & (prev_rate > 0) & (deviation > deviation_pct), True).otherwise(False)
    )
    return rates_with_anomaly
