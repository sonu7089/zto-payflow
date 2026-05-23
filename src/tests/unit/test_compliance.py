import pytest
from datetime import datetime, date
from decimal import Decimal
from pyspark.sql import Row
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DateType, DecimalType
from src.jobs.stage6_output import generate_aml_report, generate_reconciliation_report

@pytest.fixture(scope="module")
def compliance_config():
    return {
        "compliance": {
            "aml_threshold_usd": 10000,
            "structuring_window_hours": 24,
            "structuring_min_txn_count": 3,
            "high_risk_countries": ["RU", "IR", "KP", "SY", "CU", "VE", "MM", "BY"]
        }
    }

@pytest.fixture(scope="module")
def compliance_test_df(spark):
    schema = StructType([
        StructField("txn_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("txn_type", StringType(), True),
        StructField("amount_usd", DecimalType(18, 2), True),
        StructField("amount", DecimalType(18, 2), True),
        StructField("currency", StringType(), True),
        StructField("txn_timestamp", TimestampType(), True),
        StructField("txn_date", DateType(), True),
        StructField("source_country", StringType(), True),
        StructField("dest_country", StringType(), True),
        StructField("status", StringType(), True),
        StructField("failure_reason", StringType(), True)
    ])
    
    data = [
        # USR-004: Structuring attempt on Jan 15
        Row(
            txn_id="TXN-001",
            user_id="USR-004",
            merchant_id="MER-001",
            txn_type="payment",
            amount_usd=Decimal("9500.00"),
            amount=Decimal("9500.00"),
            currency="USD",
            txn_timestamp=datetime(2024, 1, 15, 12, 0, 0),
            txn_date=date(2024, 1, 15),
            source_country="US",
            dest_country="US",
            status="completed",
            failure_reason=None
        ),
        Row(
            txn_id="TXN-002",
            user_id="USR-004",
            merchant_id="MER-001",
            txn_type="payment",
            amount_usd=Decimal("9800.00"),
            amount=Decimal("9800.00"),
            currency="USD",
            txn_timestamp=datetime(2024, 1, 15, 12, 5, 0),
            txn_date=date(2024, 1, 15),
            source_country="US",
            dest_country="US",
            status="completed",
            failure_reason=None
        ),
        Row(
            txn_id="TXN-003",
            user_id="USR-004",
            merchant_id="MER-001",
            txn_type="payment",
            amount_usd=Decimal("1000.00"),
            amount=Decimal("1000.00"),
            currency="USD",
            txn_timestamp=datetime(2024, 1, 15, 12, 10, 0),
            txn_date=date(2024, 1, 15),
            source_country="US",
            dest_country="US",
            status="completed",
            failure_reason=None
        ),
        
        # USR-005: Large + high-risk country on Jan 16 (dest_country="RU")
        Row(
            txn_id="TXN-004",
            user_id="USR-005",
            merchant_id="MER-002",
            txn_type="payment",
            amount_usd=Decimal("12000.00"),
            amount=Decimal("12000.00"),
            currency="USD",
            txn_timestamp=datetime(2024, 1, 16, 10, 0, 0),
            txn_date=date(2024, 1, 16),
            source_country="US",
            dest_country="RU",
            status="completed",
            failure_reason=None
        ),
        
        # Failure and other currencies on Jan 15
        Row(
            txn_id="TXN-005",
            user_id="USR-006",
            merchant_id="MER-003",
            txn_type="payment",
            amount_usd=Decimal("100.00"),
            amount=Decimal("100.00"),
            currency="USD",
            txn_timestamp=datetime(2024, 1, 15, 15, 0, 0),
            txn_date=date(2024, 1, 15),
            source_country="US",
            dest_country="US",
            status="failed",
            failure_reason="insufficient_funds"
        ),
        Row(
            txn_id="TXN-006",
            user_id="USR-007",
            merchant_id="MER-004",
            txn_type="payment",
            amount_usd=Decimal("200.00"),
            amount=Decimal("180.00"),
            currency="EUR",
            txn_timestamp=datetime(2024, 1, 15, 16, 0, 0),
            txn_date=date(2024, 1, 15),
            source_country="DE",
            dest_country="FR",
            status="pending",
            failure_reason=None
        )
    ]
    
    return spark.createDataFrame(data, schema=schema)

def test_large_transaction_flagged(compliance_test_df, compliance_config):
    aml_df = generate_aml_report(compliance_test_df, compliance_config)
    row = aml_df.filter(aml_df.txn_id == "TXN-004").first()
    assert row is not None
    assert "RULE_1_LARGE_TXN" in row["triggered_rules"]

def test_structuring_multi_txn_rule(compliance_test_df, compliance_config):
    aml_df = generate_aml_report(compliance_test_df, compliance_config)
    row = aml_df.filter(aml_df.txn_id == "TXN-003").first()
    assert row is not None
    assert "RULE_2_STRUCTURING" in row["triggered_rules"]
    assert row["alert_severity"] == "high"

def test_high_risk_country_trigger(compliance_test_df, compliance_config):
    aml_df = generate_aml_report(compliance_test_df, compliance_config)
    row = aml_df.filter(aml_df.txn_id == "TXN-004").first()
    assert row is not None
    assert "RULE_3_HIGH_RISK_COUNTRY" in row["triggered_rules"]

def test_alert_severity_assignment(compliance_test_df, compliance_config):
    aml_df = generate_aml_report(compliance_test_df, compliance_config)
    row = aml_df.filter(aml_df.txn_id == "TXN-004").first()
    # Large transaction + High risk country should be critical
    assert row["alert_severity"] == "critical"

def test_reconciliation_status_breakdown(compliance_test_df):
    recon_df = generate_reconciliation_report(compliance_test_df)
    row_jan15 = recon_df.filter(recon_df.txn_date == date(2024, 1, 15)).first()
    assert row_jan15 is not None
    # Jan 15 has TXN-001 (completed), TXN-002 (completed), TXN-003 (completed), TXN-005 (failed), TXN-006 (pending)
    assert row_jan15["completed_count"] == 3
    assert row_jan15["failed_count"] == 1
    assert row_jan15["pending_count"] == 1
    assert row_jan15["reversed_count"] == 0

def test_reconciliation_currency_volumes(compliance_test_df):
    recon_df = generate_reconciliation_report(compliance_test_df)
    row_jan15 = recon_df.filter(recon_df.txn_date == date(2024, 1, 15)).first()
    assert row_jan15 is not None
    
    # Currency volumes map check
    currency_volumes = row_jan15["currency_volumes"]
    assert currency_volumes["USD"] == Decimal("20400.00")  # 9500 + 9800 + 1000 + 100
    assert currency_volumes["EUR"] == Decimal("180.00")

def test_reconciliation_failure_reasons(compliance_test_df):
    recon_df = generate_reconciliation_report(compliance_test_df)
    row_jan15 = recon_df.filter(recon_df.txn_date == date(2024, 1, 15)).first()
    assert row_jan15 is not None
    
    # Failure reasons map check
    failure_reasons = row_jan15["failure_reasons"]
    assert failure_reasons["insufficient_funds"] == 1
    assert failure_reasons["risk_blocked"] == 0
