from typing import List
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

def point_in_time_join(
    fact_df: DataFrame,
    dim_df: DataFrame,
    fact_time_col: str,           # e.g., "txn_timestamp"
    dim_key_col: str,             # e.g., "merchant_id"
    fact_key_col: str,            # e.g., "merchant_id"
    dim_valid_from_col: str,      # "valid_from"
    dim_valid_to_col: str,        # "valid_to"
    select_dim_cols: List[str],   # Which dim columns to bring over
    prefix: str = ""              # Prefix for dim columns to avoid collision
) -> DataFrame:
    """Performs a point-in-time join between a fact table and an SCD2 dimension.
    
    Join condition:
      fact.key = dim.key
      AND dim.valid_from <= fact.timestamp
      AND (dim.valid_to > fact.timestamp OR dim.valid_to IS NULL)
    
    Edge cases:
      - NULL valid_to (current record) via coalesce to far-future sentinel
      - Transactions exactly at valid_from boundary (inclusive)
      - Transactions exactly at valid_to boundary (exclusive — belongs to next version)
      - No matching dimension record → left join preserves transaction with NULL dim fields
    """
    # Detect if broadcast hint is present on dim_df
    is_broadcast = False
    try:
        logical_plan = dim_df._jdf.queryExecution().logical().toString()
        if "ResolvedHint" in logical_plan or "BroadcastHint" in logical_plan:
            is_broadcast = True
    except Exception:
        pass

    # Rename dim columns to avoid collision
    dim_key_temp = "_dim_temp_key"
    dim_from_temp = "_dim_temp_valid_from"
    dim_to_temp = "_dim_temp_valid_to"
    
    select_exprs = [
        F.col(dim_key_col).alias(dim_key_temp),
        F.col(dim_valid_from_col).alias(dim_from_temp),
        F.col(dim_valid_to_col).alias(dim_to_temp)
    ]
    
    for col in select_dim_cols:
        select_exprs.append(F.col(col).alias(f"{prefix}{col}"))
        
    dim_prepared = dim_df.select(*select_exprs)
    
    if is_broadcast:
        dim_prepared = F.broadcast(dim_prepared)
        
    sentinel_ts = F.to_timestamp(F.lit("9999-12-31 23:59:59.999999"))
    
    join_cond = (
        (fact_df[fact_key_col] == dim_prepared[dim_key_temp]) &
        (dim_prepared[dim_from_temp] <= fact_df[fact_time_col]) &
        (F.coalesce(dim_prepared[dim_to_temp], sentinel_ts) > fact_df[fact_time_col])
    )
    
    joined_df = fact_df.join(dim_prepared, on=join_cond, how="left")
    joined_df = joined_df.drop(dim_key_temp, dim_from_temp, dim_to_temp)
    
    return joined_df

def check_scd2_overlaps(df: DataFrame, entity_key_col: str, valid_from_col: str, valid_to_col: str) -> int:
    """Checks for overlapping versions for each entity.
    
    Returns:
        int: Number of records that overlap.
    """
    window_spec = Window.partitionBy(entity_key_col).orderBy(valid_from_col)
    next_from = F.lead(valid_from_col).over(window_spec)
    
    sentinel_ts = F.to_timestamp(F.lit("9999-12-31 23:59:59.999999"))
    valid_to_cmp = F.coalesce(F.col(valid_to_col), sentinel_ts)
    
    overlaps = df.withColumn("next_from", next_from).filter(
        F.col("next_from").isNotNull() & (valid_to_cmp > F.col("next_from"))
    )
    return overlaps.count()

def check_scd2_single_current(df: DataFrame, entity_key_col: str, is_current_col: str) -> int:
    """Checks that for each entity, the count of is_current=True is exactly 1.
    
    Returns:
        int: Count of entity keys that do not have exactly 1 current record.
    """
    counts = df.groupBy(entity_key_col).agg(
        F.sum(F.when(F.col(is_current_col) == True, 1).otherwise(0)).alias("current_count")
    )
    invalid_entities = counts.filter(F.col("current_count") != 1)
    return invalid_entities.count()

def check_scd2_valid_range(df: DataFrame, valid_from_col: str, valid_to_col: str) -> int:
    """Checks if valid_from < valid_to (when valid_to is not null).
    
    Returns:
        int: Count of records that fail this check.
    """
    return df.filter(F.col(valid_to_col).isNotNull() & (F.col(valid_from_col) >= F.col(valid_to_col))).count()

def check_scd2_monotonic_from(df: DataFrame, entity_key_col: str, valid_from_col: str) -> int:
    """Checks if there are duplicate valid_from dates for the same entity key.
    
    Returns:
        int: Count of duplicate start times.
    """
    window_spec = Window.partitionBy(entity_key_col).orderBy(valid_from_col)
    next_from = F.lead(valid_from_col).over(window_spec)
    duplicates = df.withColumn("next_from", next_from).filter(F.col("next_from") == F.col(valid_from_col))
    return duplicates.count()
