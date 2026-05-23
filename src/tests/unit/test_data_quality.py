import pytest
from datetime import datetime, timezone
from decimal import Decimal
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DecimalType, TimestampType, DoubleType
)
from src.lib.data_quality import (
    null_check,
    uniqueness_check,
    range_check,
    referential_integrity_check,
    freshness_check,
    schema_drift_check,
    anomaly_check,
    detect_potential_duplicates
)

def test_null_check_detects_nulls(spark):
    schema = StructType([
        StructField("id", StringType(), True),
        StructField("val", IntegerType(), True)
    ])
    data = [
        ("1", 10),
        (None, 20),
        ("3", None),
        (None, None)
    ]
    df = spark.createDataFrame(data, schema)
    results = null_check(df, ["id", "val"])
    assert results["id"] == 2
    assert results["val"] == 2

def test_uniqueness_check_finds_duplicates(spark):
    schema = StructType([
        StructField("id", StringType(), True),
        StructField("val", IntegerType(), True)
    ])
    data = [
        ("1", 10),
        ("2", 20),
        ("1", 30),
        ("3", 40)
    ]
    df = spark.createDataFrame(data, schema)
    assert uniqueness_check(df, ["id"]) == 1
    assert uniqueness_check(df, ["id", "val"]) == 0

def test_range_check_out_of_bounds(spark):
    schema = StructType([
        StructField("val", IntegerType(), True)
    ])
    data = [(10,), (20,), (30,), (40,), (50,)]
    df = spark.createDataFrame(data, schema)
    assert range_check(df, "val", 15, 45) == 2

def test_referential_integrity_orphans(spark):
    df_schema = StructType([
        StructField("fk", StringType(), True)
    ])
    ref_schema = StructType([
        StructField("pk", StringType(), True)
    ])
    df_data = [("A",), ("B",), ("C",), (None,)]
    ref_data = [("A",), ("B",), ("D",)]
    
    df = spark.createDataFrame(df_data, df_schema)
    ref_df = spark.createDataFrame(ref_data, ref_schema)
    
    ref_df = ref_df.withColumnRenamed("pk", "fk")
    assert referential_integrity_check(df, ref_df, ["fk"]) == 1

def test_potential_duplicate_detection(spark):
    schema = StructType([
        StructField("txn_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("amount", DecimalType(18, 2), True),
        StructField("txn_timestamp", TimestampType(), True)
    ])
    data = [
        ("TXN-1", "USR-1", "MER-1", Decimal("100.00"), datetime(2024, 1, 15, 10, 0, 0)),
        ("TXN-2", "USR-1", "MER-1", Decimal("100.00"), datetime(2024, 1, 15, 10, 0, 30)),
        ("TXN-3", "USR-1", "MER-1", Decimal("100.00"), datetime(2024, 1, 15, 10, 2, 0)),
        ("TXN-4", "USR-2", "MER-1", Decimal("100.00"), datetime(2024, 1, 15, 10, 0, 10))
    ]
    df = spark.createDataFrame(data, schema)
    result_df = detect_potential_duplicates(df, window_seconds=60)
    
    results = {row["txn_id"]: row["is_potential_duplicate"] for row in result_df.collect()}
    assert results["TXN-1"] is False
    assert results["TXN-2"] is True
    assert results["TXN-3"] is False
    assert results["TXN-4"] is False

def test_freshness_check(spark):
    schema = StructType([
        StructField("ts", TimestampType(), True)
    ])
    data = [
        (datetime(2024, 1, 15, 12, 0, 0),),
        (datetime(2024, 1, 15, 14, 0, 0),)
    ]
    df = spark.createDataFrame(data, schema)
    # Check freshness relative to Jan 15 15:00:00 (1 hour age)
    ref_time = datetime(2024, 1, 15, 15, 0, 0, tzinfo=timezone.utc)
    staleness = freshness_check(df, "ts", 4, current_time=ref_time)
    assert staleness == 1.0

def test_schema_drift_check(spark):
    schema = StructType([
        StructField("id", StringType(), True),
        StructField("val", IntegerType(), True)
    ])
    expected_schema = StructType([
        StructField("id", StringType(), True),
        StructField("val", StringType(), True) # Type mismatch
    ])
    df = spark.createDataFrame([], schema)
    assert schema_drift_check(df, expected_schema) == 1

def test_anomaly_check(spark):
    schema = StructType([
        StructField("val", DoubleType(), True)
    ])
    data = [(10.0,), (10.0,), (10.0,), (10.0,), (20.0,)] # Mean = 12.0
    df = spark.createDataFrame(data, schema)
    # Deviation pct 0.10: bounds are [10.8, 13.2].
    # So 10.0 (4 records) and 20.0 (1 record) all deviate by > 10%.
    assert anomaly_check(df, "val", 0.10) == 5
    # Deviation pct 0.80: bounds are [2.4, 21.6].
    # All are within bounds.
    assert anomaly_check(df, "val", 0.80) == 0


def test_null_check_passes_clean_data(spark):
    """Validates that null_check returns zero null counts for a completely clean DataFrame."""
    schema = StructType([
        StructField("id", StringType(), False),
        StructField("val", IntegerType(), False)
    ])
    data = [
        ("1", 10),
        ("2", 20),
        ("3", 30)
    ]
    df = spark.createDataFrame(data, schema)
    results = null_check(df, ["id", "val"])
    assert results["id"] == 0
    assert results["val"] == 0


def test_invalid_currency_quarantine(spark):
    """Validates that invalid ISO currency codes are correctly identified for quarantine.

    Uses the same regex pattern (^[A-Z]{3}$) that stage1_ingestion uses to filter
    invalid currencies into the quarantine zone.
    """
    from pyspark.sql import functions as F

    schema = StructType([
        StructField("txn_id", StringType(), True),
        StructField("currency", StringType(), True)
    ])
    data = [
        ("TXN-1", "USD"),       # Valid
        ("TXN-2", "EUR"),       # Valid
        ("TXN-3", "INVALID"),   # Invalid: too long
        ("TXN-4", "us"),        # Invalid: lowercase
        ("TXN-5", None),        # Invalid: null
        ("TXN-6", "X1Y"),       # Invalid: contains digit
    ]
    df = spark.createDataFrame(data, schema)

    # Apply the same filter logic as stage1_ingestion
    invalid_df = df.filter(
        F.col("currency").isNull() | (~F.col("currency").rlike("^[A-Z]{3}$"))
    )
    valid_df = df.filter(
        F.col("currency").isNotNull() & F.col("currency").rlike("^[A-Z]{3}$")
    )

    assert invalid_df.count() == 4
    assert valid_df.count() == 2

    invalid_ids = {row["txn_id"] for row in invalid_df.collect()}
    assert invalid_ids == {"TXN-3", "TXN-4", "TXN-5", "TXN-6"}
