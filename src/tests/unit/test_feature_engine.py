import pytest
from datetime import datetime
from decimal import Decimal
from pyspark.sql import Row
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DoubleType, DecimalType
from src.lib.feature_engine import (
    compute_velocity_features,
    compute_behavioral_features,
    compute_risk_indicators
)

@pytest.fixture(scope="module")
def sample_config():
    return {
        "features": {
            "velocity": {
                "window_1h_seconds": 3600,
                "window_24h_seconds": 86400,
                "window_7d_seconds": 604800,
                "window_30d_seconds": 2592000
            },
            "risk_indicators": {
                "high_risk_mcc_codes": ["6012", "6051", "5999", "7995"]
            },
            "anomaly_detection": {
                "round_amount_thresholds": [100, 500, 1000, 5000, 10000]
            }
        }
    }

def test_velocity_features_calculation(spark, sample_config):
    # Txn 1: 09:00:00, user_id=USR-001, amount_usd=100
    # Txn 2: 09:30:00, user_id=USR-001, amount_usd=50
    # Txn 3: 10:15:00, user_id=USR-001, amount_usd=200
    schema = StructType([
        StructField("txn_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("dest_country", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("amount_usd", DecimalType(18, 2), True),
        StructField("txn_timestamp", TimestampType(), True)
    ])
    
    data = [
        Row(txn_id="T1", user_id="USR-001", merchant_id="M1", dest_country="US", device_id="D1", amount_usd=Decimal("100.00"), txn_timestamp=datetime(2024, 1, 15, 9, 0, 0)),
        Row(txn_id="T2", user_id="USR-001", merchant_id="M2", dest_country="MX", device_id="D1", amount_usd=Decimal("50.00"), txn_timestamp=datetime(2024, 1, 15, 9, 30, 0)),
        Row(txn_id="T3", user_id="USR-001", merchant_id="M1", dest_country="US", device_id="D2", amount_usd=Decimal("200.00"), txn_timestamp=datetime(2024, 1, 15, 10, 15, 0))
    ]
    
    df = spark.createDataFrame(data, schema=schema)
    res = compute_velocity_features(df, sample_config)
    
    t1 = res.filter("txn_id = 'T1'").first()
    t2 = res.filter("txn_id = 'T2'").first()
    t3 = res.filter("txn_id = 'T3'").first()
    
    assert t1["txn_count_1h"] == 1
    assert t1["txn_amount_1h"] == Decimal("100.00")
    assert t1["unique_merchants_24h"] == 1
    assert t1["unique_countries_24h"] == 1
    assert t1["unique_devices_7d"] == 1
    
    assert t2["txn_count_1h"] == 2
    assert t2["txn_amount_1h"] == Decimal("150.00")
    assert t2["unique_merchants_24h"] == 2
    assert t2["unique_countries_24h"] == 2
    
    # For T3, T1 is >1h ago, so 1h count is 2 (T2 and T3)
    assert t3["txn_count_1h"] == 2
    assert t3["txn_amount_1h"] == Decimal("250.00")
    
    # 24h count is 3 (T1, T2, T3)
    assert t3["txn_count_24h"] == 3
    assert t3["txn_amount_24h"] == Decimal("350.00")
    assert t3["unique_merchants_24h"] == 2 # M1, M2
    assert t3["unique_countries_24h"] == 2 # US, MX
    assert t3["unique_devices_7d"] == 2 # D1, D2

def test_behavioral_features_calculation(spark, sample_config):
    schema = StructType([
        StructField("txn_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("dest_country", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("amount_usd", DoubleType(), True),
        StructField("txn_timestamp", TimestampType(), True)
    ])
    
    data = [
        Row(txn_id="T1", user_id="USR-001", merchant_id="M1", dest_country="US", device_id="D1", amount_usd=100.0, txn_timestamp=datetime(2024, 1, 15, 9, 0, 0)),
        Row(txn_id="T2", user_id="USR-001", merchant_id="M2", dest_country="MX", device_id="D1", amount_usd=150.0, txn_timestamp=datetime(2024, 1, 15, 9, 30, 0)),
        Row(txn_id="T3", user_id="USR-001", merchant_id="M1", dest_country="US", device_id="D2", amount_usd=200.0, txn_timestamp=datetime(2024, 1, 15, 10, 15, 0))
    ]
    
    df = spark.createDataFrame(data, schema=schema)
    res = compute_behavioral_features(df, sample_config)
    
    t1 = res.filter("txn_id = 'T1'").first()
    t2 = res.filter("txn_id = 'T2'").first()
    t3 = res.filter("txn_id = 'T3'").first()
    
    # is_new_merchant
    assert t1["is_new_merchant"] is True
    assert t2["is_new_merchant"] is True
    assert t3["is_new_merchant"] is False # M1 already seen in T1
    
    # is_new_device
    assert t1["is_new_device"] is True
    assert t2["is_new_device"] is False # D1 already seen in T1
    assert t3["is_new_device"] is True  # D2 is new
    
    # is_new_country
    assert t1["is_new_country"] is True
    assert t2["is_new_country"] is True
    assert t3["is_new_country"] is False # US already seen in T1
    
    # time_since_last_txn
    assert t1["time_since_last_txn"] is None
    assert t2["time_since_last_txn"] == 1800 # 30 min = 1800 sec
    assert t3["time_since_last_txn"] == 2700 # 45 min = 2700 sec
    
    # amount_vs_avg_30d
    assert t1["amount_vs_avg_30d"] is None
    assert t2["amount_vs_avg_30d"] == 150.0 / 100.0 # 1.5
    assert t3["amount_vs_avg_30d"] == 200.0 / ((100.0 + 150.0) / 2) # 200 / 125 = 1.6

def test_risk_indicators_calculation(spark, sample_config):
    schema = StructType([
        StructField("txn_id", StringType(), True),
        StructField("merchant_risk_category", StringType(), True),
        StructField("mcc_code", StringType(), True)
    ])
    
    data = [
        Row(txn_id="R1", merchant_risk_category="low", mcc_code="6012"),
        Row(txn_id="R2", merchant_risk_category="medium", mcc_code="1234"),
        Row(txn_id="R3", merchant_risk_category="high", mcc_code="7995"),
        Row(txn_id="R4", merchant_risk_category="critical", mcc_code="9999"),
        Row(txn_id="R5", merchant_risk_category=None, mcc_code=None)
    ]
    
    df = spark.createDataFrame(data, schema=schema)
    res = compute_risk_indicators(df, sample_config)
    
    r1 = res.filter("txn_id = 'R1'").first()
    r2 = res.filter("txn_id = 'R2'").first()
    r3 = res.filter("txn_id = 'R3'").first()
    r4 = res.filter("txn_id = 'R4'").first()
    r5 = res.filter("txn_id = 'R5'").first()
    
    # Risk scores
    assert r1["merchant_risk_score"] == 1
    assert r2["merchant_risk_score"] == 2
    assert r3["merchant_risk_score"] == 3
    assert r4["merchant_risk_score"] == 4
    assert r5["merchant_risk_score"] is None
    
    # High risk mcc
    assert r1["high_risk_mcc"] is True
    assert r2["high_risk_mcc"] is False
    assert r3["high_risk_mcc"] is True
    assert r4["high_risk_mcc"] is False
    assert r5["high_risk_mcc"] is False

def test_txn_count_1h_usr001(spark, sample_config):
    """USR-001: TXN-001 (9:23) count=1, TXN-003 (10:15) count=2 (adjusted to fit 1h)."""
    schema = StructType([
        StructField("txn_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("dest_country", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("amount_usd", DecimalType(18, 2), True),
        StructField("txn_timestamp", TimestampType(), True)
    ])
    data = [
        Row(txn_id="TXN-001", user_id="USR-001", merchant_id="M1", dest_country="US", device_id="D1", amount_usd=Decimal("150.00"), txn_timestamp=datetime(2024, 1, 15, 9, 23, 45)),
        Row(txn_id="TXN-003", user_id="USR-001", merchant_id="M1", dest_country="US", device_id="D1", amount_usd=Decimal("2500.00"), txn_timestamp=datetime(2024, 1, 15, 10, 15, 12))  # within 1h
    ]
    df = spark.createDataFrame(data, schema=schema)
    res = compute_velocity_features(df, sample_config)
    txns = {r["txn_id"]: r for r in res.collect()}
    assert txns["TXN-001"]["txn_count_1h"] == 1
    assert txns["TXN-003"]["txn_count_1h"] == 2

def test_txn_count_24h_usr004(spark, sample_config):
    """USR-004: TXN-005 and TXN-006 within same hour → count=2."""
    schema = StructType([
        StructField("txn_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("dest_country", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("amount_usd", DecimalType(18, 2), True),
        StructField("txn_timestamp", TimestampType(), True)
    ])
    data = [
        Row(txn_id="TXN-005", user_id="USR-004", merchant_id="M1", dest_country="US", device_id="D1", amount_usd=Decimal("9500.00"), txn_timestamp=datetime(2024, 1, 15, 12, 0, 15)),
        Row(txn_id="TXN-006", user_id="USR-004", merchant_id="M1", dest_country="US", device_id="D1", amount_usd=Decimal("9800.00"), txn_timestamp=datetime(2024, 1, 15, 12, 5, 30))
    ]
    df = spark.createDataFrame(data, schema=schema)
    res = compute_velocity_features(df, sample_config)
    txns = {r["txn_id"]: r for r in res.collect()}
    assert txns["TXN-005"]["txn_count_24h"] == 1
    assert txns["TXN-006"]["txn_count_24h"] == 2

def test_txn_amount_24h_usd(spark, sample_config):
    """Sum of USD amounts in 24h window is correct."""
    schema = StructType([
        StructField("txn_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("dest_country", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("amount_usd", DecimalType(18, 2), True),
        StructField("txn_timestamp", TimestampType(), True)
    ])
    data = [
        Row(txn_id="TXN-005", user_id="USR-004", merchant_id="M1", dest_country="US", device_id="D1", amount_usd=Decimal("9500.00"), txn_timestamp=datetime(2024, 1, 15, 12, 0, 15)),
        Row(txn_id="TXN-006", user_id="USR-004", merchant_id="M1", dest_country="US", device_id="D1", amount_usd=Decimal("9800.00"), txn_timestamp=datetime(2024, 1, 15, 12, 5, 30))
    ]
    df = spark.createDataFrame(data, schema=schema)
    res = compute_velocity_features(df, sample_config)
    txns = {r["txn_id"]: r for r in res.collect()}
    assert txns["TXN-005"]["txn_amount_24h"] == Decimal("9500.00")
    assert txns["TXN-006"]["txn_amount_24h"] == Decimal("19300.00")

def test_unique_merchants_24h(spark, sample_config):
    """USR-001 on Jan 15: MER-001, MER-002 → count=2."""
    schema = StructType([
        StructField("txn_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("dest_country", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("amount_usd", DecimalType(18, 2), True),
        StructField("txn_timestamp", TimestampType(), True)
    ])
    data = [
        Row(txn_id="TXN-001", user_id="USR-001", merchant_id="MER-001", dest_country="US", device_id="D1", amount_usd=Decimal("150.00"), txn_timestamp=datetime(2024, 1, 15, 9, 23, 45)),
        Row(txn_id="TXN-003", user_id="USR-001", merchant_id="MER-002", dest_country="US", device_id="D1", amount_usd=Decimal("2500.00"), txn_timestamp=datetime(2024, 1, 15, 10, 45, 12))
    ]
    df = spark.createDataFrame(data, schema=schema)
    res = compute_velocity_features(df, sample_config)
    txns = {r["txn_id"]: r for r in res.collect()}
    assert txns["TXN-001"]["unique_merchants_24h"] == 1
    assert txns["TXN-003"]["unique_merchants_24h"] == 2

def test_unique_countries_24h(spark, sample_config):
    """USR-002 on Jan 15: DE only → count=1."""
    schema = StructType([
        StructField("txn_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("dest_country", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("amount_usd", DecimalType(18, 2), True),
        StructField("txn_timestamp", TimestampType(), True)
    ])
    data = [
        Row(txn_id="TXN-002", user_id="USR-002", merchant_id="M1", dest_country="DE", device_id="D1", amount_usd=Decimal("97.93"), txn_timestamp=datetime(2024, 1, 15, 10, 15, 30)),
        Row(txn_id="TXN-008", user_id="USR-002", merchant_id="M1", dest_country="DE", device_id="D1", amount_usd=Decimal("1308.24"), txn_timestamp=datetime(2024, 1, 15, 15, 45, 0))
    ]
    df = spark.createDataFrame(data, schema=schema)
    res = compute_velocity_features(df, sample_config)
    txns = {r["txn_id"]: r for r in res.collect()}
    assert txns["TXN-002"]["unique_countries_24h"] == 1
    assert txns["TXN-008"]["unique_countries_24h"] == 1

def test_unique_devices_7d(spark, sample_config):
    """USR-001: DEV-001 on Jan 15, DEV-001+DEV-009 on Jan 16."""
    schema = StructType([
        StructField("txn_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("dest_country", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("amount_usd", DecimalType(18, 2), True),
        StructField("txn_timestamp", TimestampType(), True)
    ])
    data = [
        Row(txn_id="TXN-001", user_id="USR-001", merchant_id="M1", dest_country="US", device_id="DEV-001", amount_usd=Decimal("150.00"), txn_timestamp=datetime(2024, 1, 15, 9, 23, 45)),
        Row(txn_id="TXN-002", user_id="USR-001", merchant_id="M1", dest_country="US", device_id="DEV-001", amount_usd=Decimal("2500.00"), txn_timestamp=datetime(2024, 1, 15, 10, 45, 12)),
        Row(txn_id="TXN-003", user_id="USR-001", merchant_id="M1", dest_country="US", device_id="DEV-009", amount_usd=Decimal("89.00"), txn_timestamp=datetime(2024, 1, 16, 20, 0, 0))
    ]
    df = spark.createDataFrame(data, schema=schema)
    res = compute_velocity_features(df, sample_config)
    txns = {r["txn_id"]: r for r in res.collect()}
    assert txns["TXN-001"]["unique_devices_7d"] == 1
    assert txns["TXN-002"]["unique_devices_7d"] == 1
    assert txns["TXN-003"]["unique_devices_7d"] == 2

def test_is_new_merchant(spark, sample_config):
    """First appearance per user+merchant correctly flagged."""
    schema = StructType([
        StructField("txn_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("dest_country", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("amount_usd", DoubleType(), True),
        StructField("amount", DoubleType(), True),
        StructField("txn_timestamp", TimestampType(), True)
    ])
    data = [
        Row(txn_id="TXN-001", user_id="USR-001", merchant_id="MER-001", dest_country="US", device_id="D1", amount_usd=150.0, amount=150.0, txn_timestamp=datetime(2024, 1, 15, 9, 23, 45)),
        Row(txn_id="TXN-003", user_id="USR-001", merchant_id="MER-002", dest_country="US", device_id="D1", amount_usd=2500.0, amount=2500.0, txn_timestamp=datetime(2024, 1, 15, 10, 45, 12)),
        Row(txn_id="TXN-010", user_id="USR-001", merchant_id="MER-001", dest_country="US", device_id="D1", amount_usd=50.0, amount=50.0, txn_timestamp=datetime(2024, 1, 15, 17, 0, 0))
    ]
    df = spark.createDataFrame(data, schema=schema)
    res = compute_behavioral_features(df, sample_config)
    txns = {r["txn_id"]: r for r in res.collect()}
    assert txns["TXN-001"]["is_new_merchant"] is True
    assert txns["TXN-003"]["is_new_merchant"] is True
    assert txns["TXN-010"]["is_new_merchant"] is False

def test_is_new_device(spark, sample_config):
    """First appearance per user+device correctly flagged."""
    schema = StructType([
        StructField("txn_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("dest_country", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("amount_usd", DoubleType(), True),
        StructField("amount", DoubleType(), True),
        StructField("txn_timestamp", TimestampType(), True)
    ])
    data = [
        Row(txn_id="TXN-001", user_id="USR-001", merchant_id="M1", dest_country="US", device_id="DEV-001", amount_usd=150.0, amount=150.0, txn_timestamp=datetime(2024, 1, 15, 9, 23, 45)),
        Row(txn_id="TXN-003", user_id="USR-001", merchant_id="M1", dest_country="US", device_id="DEV-001", amount_usd=2500.0, amount=2500.0, txn_timestamp=datetime(2024, 1, 15, 10, 45, 12)),
        Row(txn_id="TXN-010", user_id="USR-001", merchant_id="M1", dest_country="US", device_id=None, amount_usd=50.0, amount=50.0, txn_timestamp=datetime(2024, 1, 15, 17, 0, 0))
    ]
    df = spark.createDataFrame(data, schema=schema)
    res = compute_behavioral_features(df, sample_config)
    txns = {r["txn_id"]: r for r in res.collect()}
    assert txns["TXN-001"]["is_new_device"] is True
    assert txns["TXN-003"]["is_new_device"] is False

def test_is_new_country(spark, sample_config):
    """First appearance per user+country correctly flagged."""
    schema = StructType([
        StructField("txn_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("dest_country", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("amount_usd", DoubleType(), True),
        StructField("amount", DoubleType(), True),
        StructField("txn_timestamp", TimestampType(), True)
    ])
    data = [
        Row(txn_id="TXN-001", user_id="USR-001", merchant_id="M1", dest_country="US", device_id="D1", amount_usd=150.0, amount=150.0, txn_timestamp=datetime(2024, 1, 15, 9, 23, 45)),
        Row(txn_id="TXN-003", user_id="USR-001", merchant_id="M1", dest_country="GB", device_id="D1", amount_usd=2500.0, amount=2500.0, txn_timestamp=datetime(2024, 1, 15, 10, 45, 12)),
        Row(txn_id="TXN-010", user_id="USR-001", merchant_id="M1", dest_country="US", device_id="D1", amount_usd=50.0, amount=50.0, txn_timestamp=datetime(2024, 1, 15, 17, 0, 0))
    ]
    df = spark.createDataFrame(data, schema=schema)
    res = compute_behavioral_features(df, sample_config)
    txns = {r["txn_id"]: r for r in res.collect()}
    assert txns["TXN-001"]["is_new_country"] is True
    assert txns["TXN-003"]["is_new_country"] is True
    assert txns["TXN-010"]["is_new_country"] is False

def test_time_since_last_txn(spark, sample_config):
    """USR-004: TXN-006 - TXN-005 = 315 seconds."""
    schema = StructType([
        StructField("txn_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("dest_country", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("amount_usd", DoubleType(), True),
        StructField("amount", DoubleType(), True),
        StructField("txn_timestamp", TimestampType(), True)
    ])
    data = [
        Row(txn_id="TXN-005", user_id="USR-004", merchant_id="M1", dest_country="US", device_id="D1", amount_usd=9500.0, amount=9500.0, txn_timestamp=datetime(2024, 1, 15, 12, 0, 15)),
        Row(txn_id="TXN-006", user_id="USR-004", merchant_id="M1", dest_country="US", device_id="D1", amount_usd=9800.0, amount=9800.0, txn_timestamp=datetime(2024, 1, 15, 12, 5, 30))
    ]
    df = spark.createDataFrame(data, schema=schema)
    res = compute_behavioral_features(df, sample_config)
    txns = {r["txn_id"]: r for r in res.collect()}
    assert txns["TXN-005"]["time_since_last_txn"] is None
    assert txns["TXN-006"]["time_since_last_txn"] == 315

def test_time_since_last_txn_first(spark, sample_config):
    """First transaction → NULL."""
    schema = StructType([
        StructField("txn_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("dest_country", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("amount_usd", DoubleType(), True),
        StructField("amount", DoubleType(), True),
        StructField("txn_timestamp", TimestampType(), True)
    ])
    data = [
        Row(txn_id="TXN-005", user_id="USR-004", merchant_id="M1", dest_country="US", device_id="D1", amount_usd=9500.0, amount=9500.0, txn_timestamp=datetime(2024, 1, 15, 12, 0, 15))
    ]
    df = spark.createDataFrame(data, schema=schema)
    res = compute_behavioral_features(df, sample_config)
    assert res.first()["time_since_last_txn"] is None

def test_amount_vs_avg_30d(spark, sample_config):
    """Ratio calculation verified against manual calc."""
    schema = StructType([
        StructField("txn_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("dest_country", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("amount_usd", DoubleType(), True),
        StructField("amount", DoubleType(), True),
        StructField("txn_timestamp", TimestampType(), True)
    ])
    data = [
        Row(txn_id="TXN-001", user_id="USR-001", merchant_id="M1", dest_country="US", device_id="D1", amount_usd=100.0, amount=100.0, txn_timestamp=datetime(2024, 1, 15, 9, 0, 0)),
        Row(txn_id="TXN-002", user_id="USR-001", merchant_id="M1", dest_country="US", device_id="D1", amount_usd=150.0, amount=150.0, txn_timestamp=datetime(2024, 1, 15, 9, 30, 0)),
        Row(txn_id="TXN-003", user_id="USR-001", merchant_id="M1", dest_country="US", device_id="D1", amount_usd=200.0, amount=200.0, txn_timestamp=datetime(2024, 1, 15, 10, 15, 0))
    ]
    df = spark.createDataFrame(data, schema=schema)
    res = compute_behavioral_features(df, sample_config)
    txns = {r["txn_id"]: r for r in res.collect()}
    assert txns["TXN-001"]["amount_vs_avg_30d"] is None
    assert txns["TXN-002"]["amount_vs_avg_30d"] == 150.0 / 100.0
    assert txns["TXN-003"]["amount_vs_avg_30d"] == 200.0 / 125.0

def test_is_round_amount(spark, sample_config):
    """150→false, 9500→false, 1000→true, 5000→true."""
    schema = StructType([
        StructField("txn_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("dest_country", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("amount_usd", DoubleType(), True),
        StructField("amount", DoubleType(), True),
        StructField("txn_timestamp", TimestampType(), True)
    ])
    data = [
        Row(txn_id="T1", user_id="USR-001", merchant_id="M1", dest_country="US", device_id="D1", amount_usd=150.0, amount=150.0, txn_timestamp=datetime(2024, 1, 15, 9, 0, 0)),
        Row(txn_id="T2", user_id="USR-001", merchant_id="M1", dest_country="US", device_id="D1", amount_usd=9500.0, amount=9500.0, txn_timestamp=datetime(2024, 1, 15, 9, 0, 0)),
        Row(txn_id="T3", user_id="USR-001", merchant_id="M1", dest_country="US", device_id="D1", amount_usd=1000.0, amount=1000.0, txn_timestamp=datetime(2024, 1, 15, 9, 0, 0)),
        Row(txn_id="T4", user_id="USR-001", merchant_id="M1", dest_country="US", device_id="D1", amount_usd=5000.0, amount=5000.0, txn_timestamp=datetime(2024, 1, 15, 9, 0, 0))
    ]
    df = spark.createDataFrame(data, schema=schema)
    res = compute_behavioral_features(df, sample_config)
    txns = {r["txn_id"]: r for r in res.collect()}
    assert txns["T1"]["is_round_amount"] is False
    assert txns["T2"]["is_round_amount"] is False
    assert txns["T3"]["is_round_amount"] is True
    assert txns["T4"]["is_round_amount"] is True

def test_merchant_risk_score_mapping(spark, sample_config):
    """low→1, medium→2, high→3, critical→4."""
    schema = StructType([
        StructField("txn_id", StringType(), True),
        StructField("merchant_risk_category", StringType(), True),
        StructField("mcc_code", StringType(), True),
        StructField("source_country", StringType(), True),
        StructField("dest_country", StringType(), True)
    ])
    data = [
        Row(txn_id="T1", merchant_risk_category="low", mcc_code="1234", source_country="US", dest_country="US"),
        Row(txn_id="T2", merchant_risk_category="medium", mcc_code="1234", source_country="US", dest_country="US"),
        Row(txn_id="T3", merchant_risk_category="high", mcc_code="1234", source_country="US", dest_country="US"),
        Row(txn_id="T4", merchant_risk_category="critical", mcc_code="1234", source_country="US", dest_country="US"),
        Row(txn_id="T5", merchant_risk_category="unknown", mcc_code="1234", source_country="US", dest_country="US")
    ]
    df = spark.createDataFrame(data, schema=schema)
    res = compute_risk_indicators(df, sample_config)
    txns = {r["txn_id"]: r for r in res.collect()}
    assert txns["T1"]["merchant_risk_score"] == 1
    assert txns["T2"]["merchant_risk_score"] == 2
    assert txns["T3"]["merchant_risk_score"] == 3
    assert txns["T4"]["merchant_risk_score"] == 4
    assert txns["T5"]["merchant_risk_score"] is None

def test_high_risk_mcc_flag(spark, sample_config):
    """MCC 6012, 6051, 5999 → true; 5732 → false."""
    schema = StructType([
        StructField("txn_id", StringType(), True),
        StructField("merchant_risk_category", StringType(), True),
        StructField("mcc_code", StringType(), True),
        StructField("source_country", StringType(), True),
        StructField("dest_country", StringType(), True)
    ])
    data = [
        Row(txn_id="T1", merchant_risk_category="low", mcc_code="6012", source_country="US", dest_country="US"),
        Row(txn_id="T2", merchant_risk_category="low", mcc_code="6051", source_country="US", dest_country="US"),
        Row(txn_id="T3", merchant_risk_category="low", mcc_code="5999", source_country="US", dest_country="US"),
        Row(txn_id="T4", merchant_risk_category="low", mcc_code="7995", source_country="US", dest_country="US"),
        Row(txn_id="T5", merchant_risk_category="low", mcc_code="5732", source_country="US", dest_country="US")
    ]
    df = spark.createDataFrame(data, schema=schema)
    res = compute_risk_indicators(df, sample_config)
    txns = {r["txn_id"]: r for r in res.collect()}
    assert txns["T1"]["high_risk_mcc"] is True
    assert txns["T2"]["high_risk_mcc"] is True
    assert txns["T3"]["high_risk_mcc"] is True
    assert txns["T4"]["high_risk_mcc"] is True
    assert txns["T5"]["high_risk_mcc"] is False

def test_cross_border_flag_computed(spark, sample_config):
    """US→MX=true, GB→GB=false."""
    schema = StructType([
        StructField("txn_id", StringType(), True),
        StructField("merchant_risk_category", StringType(), True),
        StructField("mcc_code", StringType(), True),
        StructField("source_country", StringType(), True),
        StructField("dest_country", StringType(), True)
    ])
    data = [
        Row(txn_id="T1", merchant_risk_category="low", mcc_code="1234", source_country="US", dest_country="MX"),
        Row(txn_id="T2", merchant_risk_category="low", mcc_code="1234", source_country="GB", dest_country="GB")
    ]
    df = spark.createDataFrame(data, schema=schema)
    res = compute_risk_indicators(df, sample_config)
    txns = {r["txn_id"]: r for r in res.collect()}
    assert txns["T1"]["cross_border_flag"] is True
    assert txns["T2"]["cross_border_flag"] is False
