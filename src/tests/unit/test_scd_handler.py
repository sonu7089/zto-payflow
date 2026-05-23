import pytest
from datetime import datetime
from pyspark.sql import Row
from pyspark.sql.functions import broadcast
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, BooleanType
from chispa.dataframe_comparer import assert_df_equality
from src.lib.scd_handler import (
    point_in_time_join,
    check_scd2_overlaps,
    check_scd2_single_current,
    check_scd2_valid_range,
    check_scd2_monotonic_from
)

def test_pit_join_selects_correct_version(spark, sample_transactions, sample_merchants):
    # Filter to transactions of MER-002
    txns = sample_transactions.filter("merchant_id = 'MER-002'")
    
    # We want to bring over 'risk_category'
    result = point_in_time_join(
        fact_df=txns,
        dim_df=sample_merchants,
        fact_time_col="txn_timestamp",
        dim_key_col="merchant_id",
        fact_key_col="merchant_id",
        dim_valid_from_col="valid_from",
        dim_valid_to_col="valid_to",
        select_dim_cols=["risk_category"],
        prefix="mer_"
    )
    
    # TXN-20240115-003 is 2024-01-15T10:45:12Z.
    # MER-002 version 1: onboarding_date=2023-03-15, valid_from=2023-03-15, valid_to=2023-12-31, risk_category=medium
    # MER-002 version 2: onboarding_date=2023-03-15, valid_from=2024-01-01, valid_to=None, risk_category=high
    # So for 2024-01-15, it should be 'high'.
    
    txn_row = result.filter("txn_id = 'TXN-20240115-003'").first()
    assert txn_row is not None
    assert txn_row["mer_risk_category"] == "high"

def test_pit_join_boundary_condition(spark):
    # Boundary test for USR-004
    # USR-004 transition happens at exactly 2024-01-15T00:00:00Z.
    # Let's create transactions exactly before and at the boundary:
    # Txn 1: 2024-01-14T23:59:59Z -> should use old version (kyc_level=basic)
    # Txn 2: 2024-01-15T00:00:00Z -> should use new version (kyc_level=enhanced)
    
    schema_txns = StructType([
        StructField("txn_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("txn_timestamp", TimestampType(), True)
    ])
    
    txns_data = [
        Row(txn_id="TXN-BEFORE", user_id="USR-004", txn_timestamp=datetime(2024, 1, 14, 23, 59, 59)),
        Row(txn_id="TXN-ON", user_id="USR-004", txn_timestamp=datetime(2024, 1, 15, 0, 0, 0))
    ]
    txns_df = spark.createDataFrame(txns_data, schema=schema_txns)
    
    schema_dim = StructType([
        StructField("user_id", StringType(), True),
        StructField("kyc_level", StringType(), True),
        StructField("valid_from", TimestampType(), True),
        StructField("valid_to", TimestampType(), True)
    ])
    
    dim_data = [
        Row(user_id="USR-004", kyc_level="basic", valid_from=datetime(2023, 1, 1), valid_to=datetime(2024, 1, 15)),
        Row(user_id="USR-004", kyc_level="enhanced", valid_from=datetime(2024, 1, 15), valid_to=None)
    ]
    dim_df = spark.createDataFrame(dim_data, schema=schema_dim)
    
    result = point_in_time_join(
        fact_df=txns_df,
        dim_df=dim_df,
        fact_time_col="txn_timestamp",
        dim_key_col="user_id",
        fact_key_col="user_id",
        dim_valid_from_col="valid_from",
        dim_valid_to_col="valid_to",
        select_dim_cols=["kyc_level"],
        prefix="usr_"
    )
    
    before_row = result.filter("txn_id = 'TXN-BEFORE'").first()
    on_row = result.filter("txn_id = 'TXN-ON'").first()
    
    assert before_row is not None
    assert before_row["usr_kyc_level"] == "basic"
    
    assert on_row is not None
    assert on_row["usr_kyc_level"] == "enhanced"

def test_pit_join_current_record(spark):
    # Merchants with valid_to = null match correctly
    schema_txns = StructType([
        StructField("txn_id", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("txn_timestamp", TimestampType(), True)
    ])
    schema_dim = StructType([
        StructField("merchant_id", StringType(), True),
        StructField("risk_category", StringType(), True),
        StructField("valid_from", TimestampType(), True),
        StructField("valid_to", TimestampType(), True)
    ])
    
    txns_df = spark.createDataFrame([
        Row(txn_id="TXN-1", merchant_id="MER-001", txn_timestamp=datetime(2024, 5, 20))
    ], schema=schema_txns)
    dim_df = spark.createDataFrame([
        Row(merchant_id="MER-001", risk_category="low", valid_from=datetime(2024, 1, 1), valid_to=None)
    ], schema=schema_dim)
    
    result = point_in_time_join(
        fact_df=txns_df,
        dim_df=dim_df,
        fact_time_col="txn_timestamp",
        dim_key_col="merchant_id",
        fact_key_col="merchant_id",
        dim_valid_from_col="valid_from",
        dim_valid_to_col="valid_to",
        select_dim_cols=["risk_category"]
    )
    
    row = result.first()
    assert row is not None
    assert row["risk_category"] == "low"

def test_pit_join_no_match_preserved(spark):
    # Unknown merchant_id -> left join preserves transaction with NULL dim fields
    schema_txns = StructType([
        StructField("txn_id", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("txn_timestamp", TimestampType(), True)
    ])
    schema_dim = StructType([
        StructField("merchant_id", StringType(), True),
        StructField("risk_category", StringType(), True),
        StructField("valid_from", TimestampType(), True),
        StructField("valid_to", TimestampType(), True)
    ])
    
    txns_df = spark.createDataFrame([
        Row(txn_id="TXN-1", merchant_id="MER-UNKNOWN", txn_timestamp=datetime(2024, 5, 20))
    ], schema=schema_txns)
    dim_df = spark.createDataFrame([
        Row(merchant_id="MER-001", risk_category="low", valid_from=datetime(2024, 1, 1), valid_to=None)
    ], schema=schema_dim)
    
    result = point_in_time_join(
        fact_df=txns_df,
        dim_df=dim_df,
        fact_time_col="txn_timestamp",
        dim_key_col="merchant_id",
        fact_key_col="merchant_id",
        dim_valid_from_col="valid_from",
        dim_valid_to_col="valid_to",
        select_dim_cols=["risk_category"],
        prefix="mer_"
    )
    
    row = result.first()
    assert row is not None
    assert row["merchant_id"] == "MER-UNKNOWN"
    assert row["mer_risk_category"] is None

def test_pit_join_null_join_key(spark):
    # Transaction with null merchant_id -> row preserved, dim cols null
    schema_txns = StructType([
        StructField("txn_id", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("txn_timestamp", TimestampType(), True)
    ])
    schema_dim = StructType([
        StructField("merchant_id", StringType(), True),
        StructField("risk_category", StringType(), True),
        StructField("valid_from", TimestampType(), True),
        StructField("valid_to", TimestampType(), True)
    ])
    
    txns_df = spark.createDataFrame([
        Row(txn_id="TXN-1", merchant_id=None, txn_timestamp=datetime(2024, 5, 20))
    ], schema=schema_txns)
    dim_df = spark.createDataFrame([
        Row(merchant_id="MER-001", risk_category="low", valid_from=datetime(2024, 1, 1), valid_to=None)
    ], schema=schema_dim)
    
    result = point_in_time_join(
        fact_df=txns_df,
        dim_df=dim_df,
        fact_time_col="txn_timestamp",
        dim_key_col="merchant_id",
        fact_key_col="merchant_id",
        dim_valid_from_col="valid_from",
        dim_valid_to_col="valid_to",
        select_dim_cols=["risk_category"],
        prefix="mer_"
    )
    
    row = result.first()
    assert row is not None
    assert row["merchant_id"] is None
    assert row["mer_risk_category"] is None

def test_scd2_integrity_no_overlaps(spark):
    # Check that overlapping records are correctly detected
    # Valid: MER-1 v1: Jan 1 to Jan 10, v2: Jan 10 to None
    # Invalid: MER-2 v1: Jan 1 to Jan 12, v2: Jan 10 to None (overlap Jan 10 - Jan 12)
    schema_dim = StructType([
        StructField("merchant_id", StringType(), True),
        StructField("valid_from", TimestampType(), True),
        StructField("valid_to", TimestampType(), True)
    ])
    dim_data = [
        Row(merchant_id="MER-1", valid_from=datetime(2024, 1, 1), valid_to=datetime(2024, 1, 10)),
        Row(merchant_id="MER-1", valid_from=datetime(2024, 1, 10), valid_to=None),
        Row(merchant_id="MER-2", valid_from=datetime(2024, 1, 1), valid_to=datetime(2024, 1, 12)),
        Row(merchant_id="MER-2", valid_from=datetime(2024, 1, 10), valid_to=None)
    ]
    dim_df = spark.createDataFrame(dim_data, schema=schema_dim)
    
    overlaps = check_scd2_overlaps(dim_df, "merchant_id", "valid_from", "valid_to")
    assert overlaps == 1 # MER-2 overlaps

def test_scd2_integrity_single_current(spark):
    # MER-1 has exactly one is_current=True
    # MER-2 has zero is_current=True
    # MER-3 has two is_current=True
    schema_dim = StructType([
        StructField("merchant_id", StringType(), True),
        StructField("is_current", BooleanType(), True)
    ])
    dim_data = [
        Row(merchant_id="MER-1", is_current=False),
        Row(merchant_id="MER-1", is_current=True),
        Row(merchant_id="MER-2", is_current=False),
        Row(merchant_id="MER-2", is_current=False),
        Row(merchant_id="MER-3", is_current=True),
        Row(merchant_id="MER-3", is_current=True)
    ]
    dim_df = spark.createDataFrame(dim_data, schema=schema_dim)
    
    invalid_current = check_scd2_single_current(dim_df, "merchant_id", "is_current")
    assert invalid_current == 2 # MER-2 and MER-3 are invalid

def test_pit_join_with_broadcast(spark):
    # Broadcast hint doesn't change results
    schema_txns = StructType([
        StructField("txn_id", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("txn_timestamp", TimestampType(), True)
    ])
    schema_dim = StructType([
        StructField("merchant_id", StringType(), True),
        StructField("risk_category", StringType(), True),
        StructField("valid_from", TimestampType(), True),
        StructField("valid_to", TimestampType(), True)
    ])
    
    txns_df = spark.createDataFrame([
        Row(txn_id="TXN-1", merchant_id="MER-001", txn_timestamp=datetime(2024, 5, 20))
    ], schema=schema_txns)
    dim_df = spark.createDataFrame([
        Row(merchant_id="MER-001", risk_category="low", valid_from=datetime(2024, 1, 1), valid_to=None)
    ], schema=schema_dim)
    
    result = point_in_time_join(
        fact_df=txns_df,
        dim_df=broadcast(dim_df),
        fact_time_col="txn_timestamp",
        dim_key_col="merchant_id",
        fact_key_col="merchant_id",
        dim_valid_from_col="valid_from",
        dim_valid_to_col="valid_to",
        select_dim_cols=["risk_category"]
    )
    
    row = result.first()
    assert row is not None
    assert row["risk_category"] == "low"
