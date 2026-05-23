import os
import shutil
import pytest
from decimal import Decimal
from pyspark.sql import Row
from pyspark.sql.types import StructType, StructField, StringType, ArrayType, BooleanType
from src.lib.utils import get_config
from src.jobs.stage1_ingestion import run_stage_1
from src.jobs.stage2_dimensions import run_stage_2
from src.jobs.stage3_enrichment import enrich_transactions, compute_device_risk_score

@pytest.fixture(scope="module")
def enrichment_test_data(spark, tmp_path_factory):
    """Sets up stage1 and stage2 outputs in a temporary directory to use for enrichment tests."""
    temp_dir = str(tmp_path_factory.mktemp("enrichment_data"))
    cfg = get_config("local")
    raw_path = cfg["paths"]["raw"]
    staged_path = os.path.join(temp_dir, "staged").replace("\\", "/")
    output_path = os.path.join(temp_dir, "output").replace("\\", "/")
    quarantine_path = os.path.join(temp_dir, "quarantine").replace("\\", "/")
    
    temp_cfg = {
        "mode": "local",
        "paths": {
            "raw": raw_path,
            "staged": staged_path,
            "output": output_path,
            "quarantine": quarantine_path
        },
        "features": cfg.get("features", {})
    }
    
    # Run stage 1 and stage 2
    run_stage_1(spark, raw_path, staged_path, temp_cfg)
    run_stage_2(spark, staged_path, output_path, temp_cfg)
    
    return staged_path, os.path.join(output_path, "dimensions").replace("\\", "/")

def test_device_risk_score_calculation(spark):
    """Validates device_risk_score calculation logic.
    
    DEV-015: is_emulator=true, is_rooted=true, user_ids=['USR-004']
    - is_emulator = True (+40)
    - is_rooted = True (+30)
    - device_type = mobile (0)
    - size(user_ids) = 1 (0)
    Expected score = 70
    """
    schema = StructType([
        StructField("device_id", StringType(), True),
        StructField("device_type", StringType(), True),
        StructField("is_emulator", BooleanType(), True),
        StructField("is_rooted", BooleanType(), True),
        StructField("user_ids", ArrayType(StringType()), True)
    ])
    
    # DEV-015 case: emulator+rooted
    # DEV-003 case: emulator only (+40)
    # DEV-005 case: rooted only (+30)
    # DEV-009 case: 2 user_ids (+15)
    # DEV-UNKNOWN case: device_type='unknown' (+15)
    # DEV-001 case: clean (0)
    device_data = [
        Row(device_id="DEV-015", device_type="mobile", is_emulator=True, is_rooted=True, user_ids=["USR-004"]),
        Row(device_id="DEV-003", device_type="mobile", is_emulator=True, is_rooted=False, user_ids=["USR-001"]),
        Row(device_id="DEV-005", device_type="mobile", is_emulator=False, is_rooted=True, user_ids=["USR-002"]),
        Row(device_id="DEV-009", device_type="mobile", is_emulator=False, is_rooted=False, user_ids=["USR-001", "USR-002"]),
        Row(device_id="DEV-UNKNOWN", device_type="unknown", is_emulator=False, is_rooted=False, user_ids=["USR-001"]),
        Row(device_id="DEV-001", device_type="mobile", is_emulator=False, is_rooted=False, user_ids=["USR-001"])
    ]
    df = spark.createDataFrame(device_data, schema=schema)
    res = compute_device_risk_score(df)
    
    assert res.filter("device_id = 'DEV-015'").first()["device_risk_score"] == 70
    assert res.filter("device_id = 'DEV-003'").first()["device_risk_score"] == 40
    assert res.filter("device_id = 'DEV-005'").first()["device_risk_score"] == 30
    assert res.filter("device_id = 'DEV-009'").first()["device_risk_score"] == 15
    assert res.filter("device_id = 'DEV-UNKNOWN'").first()["device_risk_score"] == 15
    assert res.filter("device_id = 'DEV-001'").first()["device_risk_score"] == 0

def test_enriched_txn_has_merchant_fields(spark, enrichment_test_data):
    staged_path, dimensions_path = enrichment_test_data
    enriched = enrich_transactions(spark, staged_path, dimensions_path)
    
    # Assert columns merchant_name, mcc_code, merchant_risk_category, merchant_country, is_verified are present
    cols = enriched.columns
    assert "merchant_name" in cols
    assert "mcc_code" in cols
    assert "merchant_risk_category" in cols
    assert "merchant_country" in cols
    assert "is_verified" in cols
    
    # TXN-20240115-003 for MER-002 should resolve to risk_category='high'
    row = enriched.filter("txn_id = 'TXN-20240115-003'").first()
    assert row is not None
    assert row["merchant_name"] == "GlobalTrade Ltd"
    assert row["merchant_risk_category"] == "high"

def test_enriched_txn_has_user_fields(spark, enrichment_test_data):
    staged_path, dimensions_path = enrichment_test_data
    enriched = enrich_transactions(spark, staged_path, dimensions_path)
    
    # Assert columns user_kyc_level, user_risk_score, user_country, account_status are present
    cols = enriched.columns
    assert "user_kyc_level" in cols
    assert "user_risk_score" in cols
    assert "user_country" in cols
    assert "account_status" in cols
    
    # Check USR-004 transition (TXN-20240115-005)
    row = enriched.filter("txn_id = 'TXN-20240115-005'").first()
    assert row is not None
    assert row["user_kyc_level"] == "enhanced"
    assert row["user_risk_score"] == 650

def test_enriched_txn_has_device_fields(spark, enrichment_test_data):
    staged_path, dimensions_path = enrichment_test_data
    enriched = enrich_transactions(spark, staged_path, dimensions_path)
    
    cols = enriched.columns
    assert "device_type" in cols
    assert "os" in cols
    assert "is_emulator" in cols
    assert "is_rooted" in cols
    assert "device_user_count" in cols
    assert "device_risk_score" in cols
    
    # TXN-20240115-006 uses DEV-003 (is_emulator=True)
    row = enriched.filter("txn_id = 'TXN-20240115-006'").first()
    assert row is not None
    assert row["is_emulator"] is True
    assert row["device_risk_score"] == 40

def test_enriched_txn_has_usd_amount(spark, enrichment_test_data):
    staged_path, dimensions_path = enrichment_test_data
    enriched = enrich_transactions(spark, staged_path, dimensions_path)
    
    cols = enriched.columns
    assert "amount_usd" in cols
    assert "exchange_rate_used" in cols
    assert "rate_lookup_type" in cols
    
    # Check EUR transaction EUR 89.99 (TXN-20240115-002) -> 97.93 USD
    row = enriched.filter("txn_id = 'TXN-20240115-002'").first()
    assert row is not None
    assert row["rate_lookup_type"] == "hourly"
    assert row["amount_usd"] == Decimal("97.93")

def test_enriched_txn_fraud_label_join(spark, enrichment_test_data):
    staged_path, dimensions_path = enrichment_test_data
    enriched = enrich_transactions(spark, staged_path, dimensions_path)
    
    cols = enriched.columns
    assert "fraud_label" in cols
    assert "fraud_type" in cols
    assert "label_source" in cols
    
    # Verify that a transaction with a label gets it
    # TXN-20240115-005 is flagged as fraud in sample_data
    row = enriched.filter("txn_id = 'TXN-20240115-005'").first()
    assert row is not None
    assert row["fraud_label"] == "fraud"
    assert row["fraud_type"] == "account_takeover"

def test_cross_border_flag(spark, enrichment_test_data):
    staged_path, dimensions_path = enrichment_test_data
    enriched = enrich_transactions(spark, staged_path, dimensions_path)
    
    # TXN-20240115-003: source_country=US, dest_country=GB -> True
    row_cross = enriched.filter("txn_id = 'TXN-20240115-003'").first()
    assert row_cross is not None
    assert row_cross["cross_border_flag"] is True
    
    # TXN-20240115-001: source_country=US, dest_country=US -> False
    row_local = enriched.filter("txn_id = 'TXN-20240115-001'").first()
    assert row_local is not None
    assert row_local["cross_border_flag"] is False

def test_null_device_id_enrichment(spark, enrichment_test_data):
    staged_path, dimensions_path = enrichment_test_data
    enriched = enrich_transactions(spark, staged_path, dimensions_path)
    
    # Find refund/txn with null device_id (TXN-20240115-010 has NULL device_id)
    row = enriched.filter("txn_id = 'TXN-20240115-010'").first()
    assert row is not None
    assert row["device_id"] is None
    assert row["device_type"] is None
    assert row["device_risk_score"] is None
