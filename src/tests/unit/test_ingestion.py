import pytest
from decimal import Decimal
from src.jobs.stage1_ingestion import (
    ingest_transactions,
    ingest_merchants,
    ingest_users,
    ingest_devices,
    ingest_fraud_labels,
    ingest_exchange_rates
)

def test_ingest_transactions_count(sample_transactions):
    assert sample_transactions.count() == 30

def test_ingest_transactions_partitioned(sample_transactions):
    dates = [row["txn_date"] for row in sample_transactions.select("txn_date").distinct().collect()]
    assert set(dates) == {"2024-01-15", "2024-01-16"}

def test_ingest_transactions_null_device_id(sample_transactions):
    # TXN-20240115-010 has device_id = null
    null_dev_row = sample_transactions.filter(sample_transactions.txn_id == "TXN-20240115-010").first()
    assert null_dev_row is not None
    assert null_dev_row["device_id"] is None

def test_ingest_transactions_negative_amount(sample_transactions):
    # TXN-20240115-010 has amount = -50.00
    neg_row = sample_transactions.filter(sample_transactions.txn_id == "TXN-20240115-010").first()
    assert neg_row is not None
    assert neg_row["amount"] == Decimal("-50.00")

def test_ingest_merchants_scd2_versions(sample_merchants):
    # MER-002 should have 2 versions
    mer_002_count = sample_merchants.filter(sample_merchants.merchant_id == "MER-002").count()
    assert mer_002_count == 2
    assert sample_merchants.count() == 18

def test_ingest_users_scd2_versions(sample_users):
    # USR-004 should have 2 versions
    usr_004_count = sample_users.filter(sample_users.user_id == "USR-004").count()
    assert usr_004_count == 2
    assert sample_users.count() == 17

def test_ingest_devices_shared_device(sample_devices):
    # DEV-009 should have multiple user_ids
    dev_009 = sample_devices.filter(sample_devices.device_id == "DEV-009").first()
    assert dev_009 is not None
    assert len(dev_009["user_ids"]) == 2
    assert set(dev_009["user_ids"]) == {"USR-001", "USR-012"}

def test_ingest_exchange_rates_count(sample_exchange_rates):
    assert sample_exchange_rates.count() == 47

def test_ingest_exchange_rates_precision(sample_exchange_rates):
    # EUR/USD exchange rate should be exactly Decimal("1.0875") on rate_date=2024-01-15, rate_hour=0
    rate = sample_exchange_rates.filter(
        (sample_exchange_rates.from_currency == "EUR") &
        (sample_exchange_rates.rate_hour == 0)
    ).first()
    assert rate is not None
    assert isinstance(rate["exchange_rate"], Decimal)
    assert rate["exchange_rate"] == Decimal("1.0875")

def test_ingest_fraud_labels_nullable_fields(sample_fraud_labels):
    # TXN-20240115-012 has label = fraud, fraud_type = card_fraud, label_source = chargeback, label_date = 2024-02-16, reviewer_id = null (empty string in CSV)
    row = sample_fraud_labels.filter(sample_fraud_labels.txn_id == "TXN-20240115-012").first()
    assert row is not None
    assert row["reviewer_id"] is None
    assert row["fraud_type"] == "card_fraud"
