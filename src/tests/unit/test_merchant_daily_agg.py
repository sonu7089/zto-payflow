import pytest
from datetime import datetime, date
from decimal import Decimal
from pyspark.sql import Row
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DateType, DecimalType
from src.jobs.stage5_aggregation import compute_merchant_daily_aggregates

@pytest.fixture(scope="module")
def merchant_agg_test_df(spark):
    schema = StructType([
        StructField("txn_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("txn_type", StringType(), True),
        StructField("amount_usd", DecimalType(18, 2), True),
        StructField("txn_timestamp", TimestampType(), True),
        StructField("txn_date", DateType(), True),
        StructField("source_country", StringType(), True),
        StructField("dest_country", StringType(), True),
        StructField("status", StringType(), True)
    ])
    
    data = [
        # MER-001 on Jan 15, 2024
        Row(
            txn_id="TXN-001",
            user_id="USR-001",
            merchant_id="MER-001",
            txn_type="payment",
            amount_usd=Decimal("150.00"),
            txn_timestamp=datetime(2024, 1, 15, 9, 23, 45),
            txn_date=date(2024, 1, 15),
            source_country="US",
            dest_country="US",
            status="completed"
        ),
        Row(
            txn_id="TXN-003",
            user_id="USR-005",
            merchant_id="MER-001",
            txn_type="payment",
            amount_usd=Decimal("2500.00"),
            txn_timestamp=datetime(2024, 1, 15, 10, 45, 12),
            txn_date=date(2024, 1, 15),
            source_country="CA",
            dest_country="US",
            status="completed"
        ),
        Row(
            txn_id="TXN-010",
            user_id="USR-001",
            merchant_id="MER-001",
            txn_type="refund",
            amount_usd=Decimal("-50.00"),
            txn_timestamp=datetime(2024, 1, 15, 17, 0, 0),
            txn_date=date(2024, 1, 15),
            source_country="US",
            dest_country="US",
            status="completed"
        ),
        # MER-010 on Jan 15, 2024
        Row(
            txn_id="TXN-005",
            user_id="USR-004",
            merchant_id="MER-010",
            txn_type="chargeback",
            amount_usd=Decimal("9500.00"),
            txn_timestamp=datetime(2024, 1, 15, 12, 0, 15),
            txn_date=date(2024, 1, 15),
            source_country="US",
            dest_country="US",
            status="completed"
        ),
        Row(
            txn_id="TXN-006",
            user_id="USR-004",
            merchant_id="MER-010",
            txn_type="payment",
            amount_usd=Decimal("9800.00"),
            txn_timestamp=datetime(2024, 1, 15, 12, 5, 30),
            txn_date=date(2024, 1, 15),
            source_country="US",
            dest_country="US",
            status="completed"
        )
    ]
    
    return spark.createDataFrame(data, schema=schema)

def test_mer001_jan15_volume(merchant_agg_test_df):
    agg_df = compute_merchant_daily_aggregates(merchant_agg_test_df)
    row = agg_df.filter((F.col("merchant_id") == "MER-001") & (F.col("agg_date") == date(2024, 1, 15))).first()
    assert row is not None
    assert row["total_txn_count"] == 3
    assert row["refund_count"] == 1
    assert row["total_amount_usd"] == Decimal("2600.00")

def test_mer001_jan15_unique_users(merchant_agg_test_df):
    agg_df = compute_merchant_daily_aggregates(merchant_agg_test_df)
    row = agg_df.filter((F.col("merchant_id") == "MER-001") & (F.col("agg_date") == date(2024, 1, 15))).first()
    assert row["unique_users"] == 2

def test_mer010_chargeback_rate(merchant_agg_test_df):
    agg_df = compute_merchant_daily_aggregates(merchant_agg_test_df)
    row = agg_df.filter((F.col("merchant_id") == "MER-010") & (F.col("agg_date") == date(2024, 1, 15))).first()
    assert row["chargeback_count"] == 1
    assert row["total_txn_count"] == 2
    assert row["chargeback_rate"] == 0.5

def test_cube_rollup_subtotals_present(merchant_agg_test_df):
    agg_df = compute_merchant_daily_aggregates(merchant_agg_test_df)
    
    # Grand total row: both merchant_id and agg_date are NULL
    grand_total = agg_df.filter(F.col("merchant_id").isNull() & F.col("agg_date").isNull()).first()
    assert grand_total is not None
    assert grand_total["total_txn_count"] == 5
    assert grand_total["total_amount_usd"] == Decimal("21900.00")  # 150 + 2500 - 50 + 9500 + 9800 = 21900

    # Merchant subtotal row (agg_date is NULL, merchant_id is not NULL)
    mer001_subtotal = agg_df.filter((F.col("merchant_id") == "MER-001") & F.col("agg_date").isNull()).first()
    assert mer001_subtotal is not None
    assert mer001_subtotal["total_txn_count"] == 3

def test_median_txn_size(merchant_agg_test_df):
    agg_df = compute_merchant_daily_aggregates(merchant_agg_test_df)
    
    # MER-010 has txns: 9500 and 9800. Median is approx 9500.00 or 9800.00 depending on approximation
    row = agg_df.filter((F.col("merchant_id") == "MER-010") & (F.col("agg_date") == date(2024, 1, 15))).first()
    assert row["median_txn_size_usd"] in [Decimal("9500.00"), Decimal("9800.00")]
    
    # MER-001 has txns: 150, 2500, -50. Sorted: -50, 150, 2500. Median should be 150.00
    row_mer1 = agg_df.filter((F.col("merchant_id") == "MER-001") & (F.col("agg_date") == date(2024, 1, 15))).first()
    assert row_mer1["median_txn_size_usd"] == Decimal("150.00")
