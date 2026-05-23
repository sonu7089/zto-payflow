import pytest
from datetime import datetime, date, timezone
from decimal import Decimal
from pyspark.sql import Row
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DateType, DecimalType, IntegerType
from src.lib.currency_converter import (
    resolve_exchange_rate,
    detect_anomalous_rates,
    normalize_to_usd
)

def test_usd_transaction_rate_is_1(spark):
    schema_txns = StructType([
        StructField("txn_id", StringType(), True),
        StructField("amount", DecimalType(18, 2), True),
        StructField("currency", StringType(), True),
        StructField("txn_timestamp", TimestampType(), True)
    ])
    schema_rates = StructType([
        StructField("rate_date", DateType(), True),
        StructField("rate_hour", IntegerType(), True),
        StructField("from_currency", StringType(), True),
        StructField("to_currency", StringType(), True),
        StructField("exchange_rate", DecimalType(10, 6), True)
    ])
    
    txns = spark.createDataFrame([
        Row(txn_id="TXN-USD", amount=Decimal("100.00"), currency="USD", txn_timestamp=datetime(2024, 1, 15, 10, 0, 0, tzinfo=timezone.utc))
    ], schema=schema_txns)
    
    rates = spark.createDataFrame([], schema=schema_rates)
    
    result = resolve_exchange_rate(txns, rates, "txn_timestamp", "currency")
    row = result.first()
    
    assert row is not None
    assert row["exchange_rate_used"] == Decimal("1.000000")
    assert row["amount_usd"] == Decimal("100.00")
    assert row["rate_lookup_type"] == "native_usd"

def test_hourly_rate_floor_lookup(spark):
    schema_txns = StructType([
        StructField("txn_id", StringType(), True),
        StructField("amount", DecimalType(18, 2), True),
        StructField("currency", StringType(), True),
        StructField("txn_timestamp", TimestampType(), True)
    ])
    schema_rates = StructType([
        StructField("rate_date", DateType(), True),
        StructField("rate_hour", IntegerType(), True),
        StructField("from_currency", StringType(), True),
        StructField("to_currency", StringType(), True),
        StructField("exchange_rate", DecimalType(10, 6), True)
    ])
    
    # txn at hour 10. Available rates: hour 0, hour 6
    txns = spark.createDataFrame([
        Row(txn_id="TXN-EUR", amount=Decimal("100.00"), currency="EUR", txn_timestamp=datetime(2024, 1, 15, 10, 15, 30, tzinfo=timezone.utc))
    ], schema=schema_txns)
    
    rates = spark.createDataFrame([
        Row(rate_date=date(2024, 1, 15), rate_hour=0, from_currency="EUR", to_currency="USD", exchange_rate=Decimal("1.0875")),
        Row(rate_date=date(2024, 1, 15), rate_hour=6, from_currency="EUR", to_currency="USD", exchange_rate=Decimal("1.0882"))
    ], schema=schema_rates)
    
    result = resolve_exchange_rate(txns, rates, "txn_timestamp", "currency")
    row = result.first()
    
    assert row is not None
    assert row["exchange_rate_used"] == Decimal("1.0882")
    assert row["rate_lookup_type"] == "hourly"

def test_hourly_rate_exact_match(spark):
    schema_txns = StructType([
        StructField("txn_id", StringType(), True),
        StructField("amount", DecimalType(18, 2), True),
        StructField("currency", StringType(), True),
        StructField("txn_timestamp", TimestampType(), True)
    ])
    schema_rates = StructType([
        StructField("rate_date", DateType(), True),
        StructField("rate_hour", IntegerType(), True),
        StructField("from_currency", StringType(), True),
        StructField("to_currency", StringType(), True),
        StructField("exchange_rate", DecimalType(10, 6), True)
    ])
    
    # txn at hour 12. Available rates: hour 0, hour 6, hour 12
    txns = spark.createDataFrame([
        Row(txn_id="TXN-EUR", amount=Decimal("100.00"), currency="EUR", txn_timestamp=datetime(2024, 1, 15, 12, 0, 0, tzinfo=timezone.utc))
    ], schema=schema_txns)
    
    rates = spark.createDataFrame([
        Row(rate_date=date(2024, 1, 15), rate_hour=0, from_currency="EUR", to_currency="USD", exchange_rate=Decimal("1.0875")),
        Row(rate_date=date(2024, 1, 15), rate_hour=6, from_currency="EUR", to_currency="USD", exchange_rate=Decimal("1.0882")),
        Row(rate_date=date(2024, 1, 15), rate_hour=12, from_currency="EUR", to_currency="USD", exchange_rate=Decimal("1.0890"))
    ], schema=schema_rates)
    
    result = resolve_exchange_rate(txns, rates, "txn_timestamp", "currency")
    row = result.first()
    
    assert row is not None
    assert row["exchange_rate_used"] == Decimal("1.0890")
    assert row["rate_lookup_type"] == "hourly"

def test_daily_fallback(spark):
    schema_txns = StructType([
        StructField("txn_id", StringType(), True),
        StructField("amount", DecimalType(18, 2), True),
        StructField("currency", StringType(), True),
        StructField("txn_timestamp", TimestampType(), True)
    ])
    schema_rates = StructType([
        StructField("rate_date", DateType(), True),
        StructField("rate_hour", IntegerType(), True),
        StructField("from_currency", StringType(), True),
        StructField("to_currency", StringType(), True),
        StructField("exchange_rate", DecimalType(10, 6), True)
    ])
    
    # txn at hour 10. Available rates: hour 0 only
    txns = spark.createDataFrame([
        Row(txn_id="TXN-MXN", amount=Decimal("100.00"), currency="MXN", txn_timestamp=datetime(2024, 1, 15, 10, 0, 0, tzinfo=timezone.utc))
    ], schema=schema_txns)
    
    rates = spark.createDataFrame([
        Row(rate_date=date(2024, 1, 15), rate_hour=0, from_currency="MXN", to_currency="USD", exchange_rate=Decimal("0.0588"))
    ], schema=schema_rates)
    
    result = resolve_exchange_rate(txns, rates, "txn_timestamp", "currency")
    row = result.first()
    
    assert row is not None
    assert row["exchange_rate_used"] == Decimal("0.0588")
    assert row["rate_lookup_type"] == "daily_fallback"

def test_previous_day_fallback(spark):
    schema_txns = StructType([
        StructField("txn_id", StringType(), True),
        StructField("amount", DecimalType(18, 2), True),
        StructField("currency", StringType(), True),
        StructField("txn_timestamp", TimestampType(), True)
    ])
    schema_rates = StructType([
        StructField("rate_date", DateType(), True),
        StructField("rate_hour", IntegerType(), True),
        StructField("from_currency", StringType(), True),
        StructField("to_currency", StringType(), True),
        StructField("exchange_rate", DecimalType(10, 6), True)
    ])
    
    # txn on Jan 16, hour 5. Available rates: Jan 15 hour 12 only (no rates on Jan 16)
    txns = spark.createDataFrame([
        Row(txn_id="TXN-SGD", amount=Decimal("100.00"), currency="SGD", txn_timestamp=datetime(2024, 1, 16, 5, 0, 0, tzinfo=timezone.utc))
    ], schema=schema_txns)
    
    rates = spark.createDataFrame([
        Row(rate_date=date(2024, 1, 15), rate_hour=12, from_currency="SGD", to_currency="USD", exchange_rate=Decimal("0.7450"))
    ], schema=schema_rates)
    
    result = resolve_exchange_rate(txns, rates, "txn_timestamp", "currency")
    row = result.first()
    
    assert row is not None
    assert row["exchange_rate_used"] == Decimal("0.7450")
    assert row["rate_lookup_type"] == "previous_day"

def test_negative_amount_preserves_sign(spark):
    schema_txns = StructType([
        StructField("txn_id", StringType(), True),
        StructField("amount", DecimalType(18, 2), True),
        StructField("currency", StringType(), True),
        StructField("txn_timestamp", TimestampType(), True)
    ])
    schema_rates = StructType([
        StructField("rate_date", DateType(), True),
        StructField("rate_hour", IntegerType(), True),
        StructField("from_currency", StringType(), True),
        StructField("to_currency", StringType(), True),
        StructField("exchange_rate", DecimalType(10, 6), True)
    ])
    
    # refund of -50 EUR
    txns = spark.createDataFrame([
        Row(txn_id="TXN-EUR-REF", amount=Decimal("-50.00"), currency="EUR", txn_timestamp=datetime(2024, 1, 15, 10, 0, 0, tzinfo=timezone.utc))
    ], schema=schema_txns)
    
    rates = spark.createDataFrame([
        Row(rate_date=date(2024, 1, 15), rate_hour=0, from_currency="EUR", to_currency="USD", exchange_rate=Decimal("1.0875"))
    ], schema=schema_rates)
    
    result = resolve_exchange_rate(txns, rates, "txn_timestamp", "currency")
    row = result.first()
    
    assert row is not None
    assert row["amount_usd"] == Decimal("-54.38") # -50.00 * 1.0875 = -54.375 -> rounded to -54.38

def test_null_rate_returns_null(spark):
    schema_txns = StructType([
        StructField("txn_id", StringType(), True),
        StructField("amount", DecimalType(18, 2), True),
        StructField("currency", StringType(), True),
        StructField("txn_timestamp", TimestampType(), True)
    ])
    schema_rates = StructType([
        StructField("rate_date", DateType(), True),
        StructField("rate_hour", IntegerType(), True),
        StructField("from_currency", StringType(), True),
        StructField("to_currency", StringType(), True),
        StructField("exchange_rate", DecimalType(10, 6), True)
    ])
    
    # unknown currency ABC
    txns = spark.createDataFrame([
        Row(txn_id="TXN-ABC", amount=Decimal("100.00"), currency="ABC", txn_timestamp=datetime(2024, 1, 15, 10, 0, 0, tzinfo=timezone.utc))
    ], schema=schema_txns)
    
    rates = spark.createDataFrame([
        Row(rate_date=date(2024, 1, 15), rate_hour=0, from_currency="EUR", to_currency="USD", exchange_rate=Decimal("1.0875"))
    ], schema=schema_rates)
    
    result = resolve_exchange_rate(txns, rates, "txn_timestamp", "currency")
    row = result.first()
    
    assert row is not None
    assert row["exchange_rate_used"] is None
    assert row["amount_usd"] is None
    assert row["rate_lookup_type"] is None

def test_amount_precision(spark):
    schema_txns = StructType([
        StructField("txn_id", StringType(), True),
        StructField("amount", DecimalType(18, 2), True),
        StructField("currency", StringType(), True),
        StructField("txn_timestamp", TimestampType(), True)
    ])
    schema_rates = StructType([
        StructField("rate_date", DateType(), True),
        StructField("rate_hour", IntegerType(), True),
        StructField("from_currency", StringType(), True),
        StructField("to_currency", StringType(), True),
        StructField("exchange_rate", DecimalType(10, 6), True)
    ])
    
    # 89.99 EUR * 1.0882 = 97.928118 -> rounded to 97.93
    txns = spark.createDataFrame([
        Row(txn_id="TXN-EUR", amount=Decimal("89.99"), currency="EUR", txn_timestamp=datetime(2024, 1, 15, 10, 15, 30, tzinfo=timezone.utc))
    ], schema=schema_txns)
    
    rates = spark.createDataFrame([
        Row(rate_date=date(2024, 1, 15), rate_hour=6, from_currency="EUR", to_currency="USD", exchange_rate=Decimal("1.0882"))
    ], schema=schema_rates)
    
    result = resolve_exchange_rate(txns, rates, "txn_timestamp", "currency")
    row = result.first()
    
    assert row is not None
    assert row["amount_usd"] == Decimal("97.93")

def test_anomalous_rate_detection(spark):
    schema_rates = StructType([
        StructField("rate_date", DateType(), True),
        StructField("rate_hour", IntegerType(), True),
        StructField("from_currency", StringType(), True),
        StructField("to_currency", StringType(), True),
        StructField("exchange_rate", DecimalType(10, 6), True)
    ])
    
    # normal: 1.0875 -> 1.0882 (no deviation)
    # anomaly: 1.0875 -> 1.2500 (>10% deviation)
    rates = spark.createDataFrame([
        Row(rate_date=date(2024, 1, 15), rate_hour=0, from_currency="EUR", to_currency="USD", exchange_rate=Decimal("1.0875")),
        Row(rate_date=date(2024, 1, 15), rate_hour=6, from_currency="EUR", to_currency="USD", exchange_rate=Decimal("1.0882")),
        Row(rate_date=date(2024, 1, 16), rate_hour=0, from_currency="EUR", to_currency="USD", exchange_rate=Decimal("1.2500"))
    ], schema=schema_rates)
    
    result = detect_anomalous_rates(rates, deviation_pct=0.10)
    
    rows = result.orderBy("rate_date", "rate_hour").collect()
    assert len(rows) == 3
    assert rows[0]["is_anomalous"] == False
    assert rows[1]["is_anomalous"] == False
    assert rows[2]["is_anomalous"] == True

def test_rate_lookup_type_column(spark):
    schema_txns = StructType([
        StructField("txn_id", StringType(), True),
        StructField("amount", DecimalType(18, 2), True),
        StructField("currency", StringType(), True),
        StructField("txn_timestamp", TimestampType(), True)
    ])
    schema_rates = StructType([
        StructField("rate_date", DateType(), True),
        StructField("rate_hour", IntegerType(), True),
        StructField("from_currency", StringType(), True),
        StructField("to_currency", StringType(), True),
        StructField("exchange_rate", DecimalType(10, 6), True)
    ])
    
    txns = spark.createDataFrame([
        Row(txn_id="TXN-USD", amount=Decimal("10.00"), currency="USD", txn_timestamp=datetime(2024, 1, 15, 10, 0, 0, tzinfo=timezone.utc)),
        Row(txn_id="TXN-EUR-H", amount=Decimal("10.00"), currency="EUR", txn_timestamp=datetime(2024, 1, 15, 10, 0, 0, tzinfo=timezone.utc)),
        Row(txn_id="TXN-EUR-D", amount=Decimal("10.00"), currency="EUR", txn_timestamp=datetime(2024, 1, 16, 5, 0, 0, tzinfo=timezone.utc)),
        Row(txn_id="TXN-GBP-P", amount=Decimal("10.00"), currency="GBP", txn_timestamp=datetime(2024, 1, 16, 5, 0, 0, tzinfo=timezone.utc))
    ], schema=schema_txns)
    
    rates = spark.createDataFrame([
        Row(rate_date=date(2024, 1, 15), rate_hour=0, from_currency="EUR", to_currency="USD", exchange_rate=Decimal("1.0875")),
        Row(rate_date=date(2024, 1, 15), rate_hour=10, from_currency="EUR", to_currency="USD", exchange_rate=Decimal("1.0882")),
        Row(rate_date=date(2024, 1, 16), rate_hour=0, from_currency="EUR", to_currency="USD", exchange_rate=Decimal("1.0890")),
        Row(rate_date=date(2024, 1, 15), rate_hour=0, from_currency="GBP", to_currency="USD", exchange_rate=Decimal("1.2700"))
    ], schema=schema_rates)
    
    result = resolve_exchange_rate(txns, rates, "txn_timestamp", "currency")
    
    rows = result.orderBy("txn_id").collect()
    assert len(rows) == 4
    
    # TXN-EUR-D should use daily_fallback (rate on Jan 16, hour 0, since txn is on Jan 16 hour 5)
    # TXN-EUR-H should use hourly (rate on Jan 15, hour 10, since txn is on Jan 15 hour 10)
    # TXN-GBP-P should use previous_day (rate on Jan 15, since no rate on Jan 16)
    # TXN-USD should use native_usd
    
    assert rows[0]["txn_id"] == "TXN-EUR-D"
    assert rows[0]["rate_lookup_type"] == "daily_fallback"
    assert rows[0]["exchange_rate_used"] == Decimal("1.0890")
    
    assert rows[1]["txn_id"] == "TXN-EUR-H"
    assert rows[1]["rate_lookup_type"] == "hourly"
    assert rows[1]["exchange_rate_used"] == Decimal("1.0882")
    
    assert rows[2]["txn_id"] == "TXN-GBP-P"
    assert rows[2]["rate_lookup_type"] == "previous_day"
    assert rows[2]["exchange_rate_used"] == Decimal("1.2700")
    
    assert rows[3]["txn_id"] == "TXN-USD"
    assert rows[3]["rate_lookup_type"] == "native_usd"
    assert rows[3]["exchange_rate_used"] == Decimal("1.000000")
