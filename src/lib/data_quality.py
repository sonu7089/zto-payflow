import os
from datetime import datetime, timezone
from dateutil.parser import parse
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, DoubleType, TimestampType
)

class DataQualityResult:
    """Holds data quality check results for validation reporting."""
    def __init__(self, check_name: str, source_table: str, records_checked: int, records_failed: int, pass_rate: float, threshold: float, status: str):
        self.check_name = check_name
        self.source_table = source_table
        self.records_checked = records_checked
        self.records_failed = records_failed
        self.pass_rate = pass_rate
        self.threshold = threshold
        self.status = status

class DataQualityEngine:
    """Runs a suite of data quality checks and records/reports the results."""
    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.results = []
        
    def add_result(self, check_name: str, source_table: str, records_checked: int, records_failed: int, threshold: float, is_warning: bool = False) -> DataQualityResult:
        """Adds a result to the suite, calculating pass rate and determining status.
        
        Args:
            check_name: Name of the check.
            source_table: Target table name.
            records_checked: Total records evaluated.
            records_failed: Total records failing the check.
            threshold: Required pass rate (0.0 to 1.0).
            is_warning: If True, failures trigger WARNING status instead of FAIL.
        """
        pass_rate = 1.0
        if records_checked > 0:
            pass_rate = (records_checked - records_failed) / records_checked
            
        if is_warning:
            status = "WARNING" if records_failed > 0 else "PASS"
        else:
            status = "PASS" if pass_rate >= threshold else "FAIL"
            
        result = DataQualityResult(
            check_name=check_name,
            source_table=source_table,
            records_checked=records_checked,
            records_failed=records_failed,
            pass_rate=pass_rate,
            threshold=threshold,
            status=status
        )
        self.results.append(result)
        return result
        
    def write_report(self, output_base_path: str, stage_name: str = "stage1"):
        """Persists the recorded DQ results to the configured data_quality folder as Parquet."""
        if not self.results:
            return
            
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
        
        run_ts = datetime.now(timezone.utc)
        data = [
            (
                r.check_name,
                r.source_table,
                int(r.records_checked),
                int(r.records_failed),
                float(r.pass_rate),
                float(r.threshold),
                r.status,
                run_ts
            )
            for r in self.results
        ]
        
        df = self.spark.createDataFrame(data, schema)
        
        report_path = os.path.join(output_base_path, "data_quality", f"{stage_name}_dq_report")
        df.write.mode("append").parquet(report_path)



# --- Core DQ Check Implementations ---

def null_check(df: DataFrame, columns: list) -> dict:
    """Returns a dictionary mapping column names to the count of nulls in those columns."""
    total = df.count()
    if total == 0:
        return {col: 0 for col in columns}
    
    agg_exprs = [F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c) for c in columns]
    row = df.select(*agg_exprs).collect()[0]
    return {c: (row[c] or 0) for c in columns}

def uniqueness_check(df: DataFrame, key_columns: list) -> int:
    """Returns the count of duplicate rows (total rows minus unique row count) based on key_columns."""
    total = df.count()
    if total == 0:
        return 0
    distinct_count = df.select(key_columns).distinct().count()
    return total - distinct_count

def range_check(df: DataFrame, column: str, min_val, max_val) -> int:
    """Returns the count of rows where the column's value falls outside the [min_val, max_val] range."""
    return df.filter((F.col(column) < min_val) | (F.col(column) > max_val)).count()

def referential_integrity_check(df: DataFrame, ref_df: DataFrame, join_keys: list) -> int:
    """Returns the count of records in df that have no matching records in ref_df.
    
    Supports composite keys and ignores cases where all join keys are null.
    """
    ref_keys = ref_df.select(join_keys).distinct()
    
    # Rename reference columns to avoid collision during join
    ref_keys_renamed = ref_keys
    for k in join_keys:
        ref_keys_renamed = ref_keys_renamed.withColumnRenamed(k, f"_ref_{k}")
        
    join_cond = [df[k] == ref_keys_renamed[f"_ref_{k}"] for k in join_keys]
    joined = df.join(ref_keys_renamed, on=join_cond, how="left")
    
    # Identify orphans (where ref key is null but original key is not null)
    # Using the first key as standard indicator
    orphan_filter = F.col(f"_ref_{join_keys[0]}").isNull() & F.col(join_keys[0]).isNotNull()
    return joined.filter(orphan_filter).count()

def freshness_check(df: DataFrame, timestamp_col: str, max_age_hours: float, current_time: datetime = None) -> float:
    """Returns the staleness in hours (difference between current_time/now and the max timestamp in df)."""
    if current_time is None:
        current_time = datetime.now(timezone.utc)
        
    stats = df.select(F.max(timestamp_col).alias("max_ts")).collect()
    if not stats or stats[0]["max_ts"] is None:
        return 0.0
        
    max_ts = stats[0]["max_ts"]
    if isinstance(max_ts, str):
        max_ts_dt = parse(max_ts)
    else:
        max_ts_dt = max_ts
        
    if max_ts_dt.tzinfo is None:
        max_ts_dt = max_ts_dt.replace(tzinfo=timezone.utc)
    if current_time.tzinfo is None:
        current_time = current_time.replace(tzinfo=timezone.utc)
        
    return (current_time - max_ts_dt).total_seconds() / 3600.0

def schema_drift_check(df: DataFrame, expected_schema: StructType) -> int:
    """Returns the count of mismatched fields (missing, extra, or type mismatches) between df and expected_schema."""
    current_fields = {f.name: f.dataType for f in df.schema.fields}
    expected_fields = {f.name: f.dataType for f in expected_schema.fields}
    
    differences = 0
    for name, dtype in expected_fields.items():
        if name not in current_fields:
            differences += 1
        elif current_fields[name] != dtype:
            differences += 1
            
    for name in current_fields:
        if name not in expected_fields:
            differences += 1
            
    return differences

def anomaly_check(df: DataFrame, column: str, deviation_pct: float) -> int:
    """Counts values that deviate from the column's mean by more than deviation_pct."""
    stats = df.select(F.mean(column).alias("mean")).collect()
    if not stats or stats[0]["mean"] is None:
        return 0
    mean_val = float(stats[0]["mean"])
    lower_bound = mean_val * (1.0 - deviation_pct)
    upper_bound = mean_val * (1.0 + deviation_pct)
    
    return df.filter((F.col(column) < lower_bound) | (F.col(column) > upper_bound)).count()

def detect_potential_duplicates(df: DataFrame, window_seconds: int = 60) -> DataFrame:
    """Flags duplicate transactions for the same user, merchant, and amount within a given time window.
    
    Adds an `is_potential_duplicate` column (boolean). Only subsequent matching transactions are flagged.
    """
    # Convert txn_timestamp to long seconds for window calculation
    df_with_secs = df.withColumn("txn_ts_secs", F.col("txn_timestamp").cast("long"))
    
    # Partition by user, merchant, and amount. Order by timestamp.
    # Look backward up to window_seconds.
    window_spec = (
        Window.partitionBy("user_id", "merchant_id", "amount")
        .orderBy("txn_ts_secs")
        .rangeBetween(-window_seconds, -1)  # Strictly preceding rows within window
    )
    
    # If the count of preceding rows is > 0, it means a potential duplicate exists
    df_flagged = df_with_secs.withColumn(
        "is_potential_duplicate",
        F.when(F.count("txn_id").over(window_spec) > 0, True).otherwise(False)
    ).drop("txn_ts_secs")
    
    return df_flagged
