import pytest
from datetime import datetime, date
from decimal import Decimal
from pyspark.sql import Row
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DateType, DecimalType
from src.jobs.stage5_aggregation import compute_user_daily_aggregates

@pytest.fixture(scope="module")
def user_agg_test_df(spark):
    schema = StructType([
        StructField("txn_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("txn_type", StringType(), True),
        StructField("amount_usd", DecimalType(18, 2), True),
        StructField("txn_timestamp", TimestampType(), True),
        StructField("txn_date", DateType(), True),
        StructField("dest_country", StringType(), True),
        StructField("channel", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("status", StringType(), True),
        StructField("fraud_label", StringType(), True)
    ])
    
    data = [
        # USR-001, Jan 15, 2024
        Row(
            txn_id="TXN-001",
            user_id="USR-001",
            merchant_id="MER-001",
            txn_type="payment",
            amount_usd=Decimal("150.00"),
            txn_timestamp=datetime(2024, 1, 15, 9, 23, 45),
            txn_date=date(2024, 1, 15),
            dest_country="US",
            channel="mobile_app",
            device_id="DEV-001",
            status="completed",
            fraud_label="not_fraud"
        ),
        Row(
            txn_id="TXN-003",
            user_id="USR-001",
            merchant_id="MER-002",
            txn_type="payment",
            amount_usd=Decimal("2500.00"),
            txn_timestamp=datetime(2024, 1, 15, 10, 45, 12),
            txn_date=date(2024, 1, 15),
            dest_country="US",
            channel="web",
            device_id="DEV-001",
            status="completed",
            fraud_label="not_fraud"
        ),
        Row(
            txn_id="TXN-010",
            user_id="USR-001",
            merchant_id="MER-001",
            txn_type="refund",
            amount_usd=Decimal("-50.00"),
            txn_timestamp=datetime(2024, 1, 15, 17, 0, 0),
            txn_date=date(2024, 1, 15),
            dest_country="US",
            channel="mobile_app",
            device_id="DEV-001",
            status="completed",
            fraud_label=None
        ),
        # USR-004, Jan 15, 2024
        Row(
            txn_id="TXN-005",
            user_id="USR-004",
            merchant_id="MER-001",
            txn_type="payment",
            amount_usd=Decimal("9500.00"),
            txn_timestamp=datetime(2024, 1, 15, 12, 0, 15),
            txn_date=date(2024, 1, 15),
            dest_country="US",
            channel="api",
            device_id="DEV-004",
            status="completed",
            fraud_label="fraud"
        ),
        Row(
            txn_id="TXN-006",
            user_id="USR-004",
            merchant_id="MER-001",
            txn_type="payment",
            amount_usd=Decimal("9800.00"),
            txn_timestamp=datetime(2024, 1, 15, 12, 5, 30),
            txn_date=date(2024, 1, 15),
            dest_country="US",
            channel="api",
            device_id="DEV-004",
            status="failed",
            fraud_label=None
        ),
        # USR-005, Jan 16, 2024 (No fraud labels at all)
        Row(
            txn_id="TXN-007",
            user_id="USR-005",
            merchant_id="MER-003",
            txn_type="payment",
            amount_usd=Decimal("100.00"),
            txn_timestamp=datetime(2024, 1, 16, 8, 0, 0),
            txn_date=date(2024, 1, 16),
            dest_country="CA",
            channel="pos",
            device_id="DEV-005",
            status="completed",
            fraud_label=None
        )
    ]
    
    return spark.createDataFrame(data, schema=schema)

def test_usr001_jan15_txn_count(user_agg_test_df):
    agg_df = compute_user_daily_aggregates(user_agg_test_df)
    row = agg_df.filter((F.col("user_id") == "USR-001") & (F.col("agg_date") == date(2024, 1, 15))).first()
    assert row is not None
    assert row["total_txn_count"] == 3

def test_usr001_jan15_total_usd(user_agg_test_df):
    agg_df = compute_user_daily_aggregates(user_agg_test_df)
    row = agg_df.filter((F.col("user_id") == "USR-001") & (F.col("agg_date") == date(2024, 1, 15))).first()
    assert row["total_amount_usd"] == Decimal("2600.00")

def test_usr001_jan15_payment_count(user_agg_test_df):
    agg_df = compute_user_daily_aggregates(user_agg_test_df)
    row = agg_df.filter((F.col("user_id") == "USR-001") & (F.col("agg_date") == date(2024, 1, 15))).first()
    assert row["payment_count"] == 2

def test_usr001_jan15_refund_count(user_agg_test_df):
    agg_df = compute_user_daily_aggregates(user_agg_test_df)
    row = agg_df.filter((F.col("user_id") == "USR-001") & (F.col("agg_date") == date(2024, 1, 15))).first()
    assert row["refund_count"] == 1

def test_usr001_jan15_unique_merchants(user_agg_test_df):
    agg_df = compute_user_daily_aggregates(user_agg_test_df)
    row = agg_df.filter((F.col("user_id") == "USR-001") & (F.col("agg_date") == date(2024, 1, 15))).first()
    assert row["unique_merchants"] == 2

def test_usr001_jan15_success_rate(user_agg_test_df):
    agg_df = compute_user_daily_aggregates(user_agg_test_df)
    row = agg_df.filter((F.col("user_id") == "USR-001") & (F.col("agg_date") == date(2024, 1, 15))).first()
    assert row["success_rate"] == 1.0

def test_usr004_jan15_channel_breakdown(user_agg_test_df):
    agg_df = compute_user_daily_aggregates(user_agg_test_df)
    row = agg_df.filter((F.col("user_id") == "USR-004") & (F.col("agg_date") == date(2024, 1, 15))).first()
    assert row["api_count"] == 2
    assert row["api_amount_usd"] == Decimal("19300.00")

def test_fraud_rate_with_labels(user_agg_test_df):
    agg_df = compute_user_daily_aggregates(user_agg_test_df)
    
    # USR-001 has two labeled transactions (both 'not_fraud') out of three
    row_usr1 = agg_df.filter((F.col("user_id") == "USR-001") & (F.col("agg_date") == date(2024, 1, 15))).first()
    assert row_usr1["labeled_txn_count"] == 2
    assert row_usr1["fraud_count"] == 0
    assert row_usr1["fraud_rate"] == 0.0

    # USR-004 has one labeled transaction ('fraud') out of two
    row_usr4 = agg_df.filter((F.col("user_id") == "USR-004") & (F.col("agg_date") == date(2024, 1, 15))).first()
    assert row_usr4["labeled_txn_count"] == 1
    assert row_usr4["fraud_count"] == 1
    assert row_usr4["fraud_rate"] == 1.0

def test_fraud_rate_without_labels(user_agg_test_df):
    agg_df = compute_user_daily_aggregates(user_agg_test_df)
    row = agg_df.filter((F.col("user_id") == "USR-005") & (F.col("agg_date") == date(2024, 1, 16))).first()
    assert row["labeled_txn_count"] == 0
    assert row["fraud_rate"] is None
