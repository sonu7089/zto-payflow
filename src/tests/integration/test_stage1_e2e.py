import os
import shutil
import json
import pytest
from src.lib.utils import get_config
from src.jobs.stage1_ingestion import run_stage_1

def test_full_ingestion_pipeline(spark):
    """Verifies that the entire ingestion pipeline runs end-to-end and produces expected staged and DQ outputs."""
    cfg = get_config("local")
    raw_path = cfg["paths"]["raw"]
    staged_path = cfg["paths"]["staged"]
    output_path = cfg["paths"]["output"]
    quarantine_path = cfg["paths"]["quarantine"]
    
    # Clean up directories before test execution
    for p in [staged_path, output_path, quarantine_path]:
        if os.path.exists(p):
            try:
                shutil.rmtree(p)
            except Exception:
                pass
                
    # Run Stage 1 orchestrator
    run_stage_1(spark, raw_path, staged_path, cfg)
    
    # Assert clean output directories exist
    assert os.path.exists(os.path.join(staged_path, "transactions"))
    assert os.path.exists(os.path.join(staged_path, "merchants"))
    assert os.path.exists(os.path.join(staged_path, "users"))
    assert os.path.exists(os.path.join(staged_path, "devices"))
    assert os.path.exists(os.path.join(staged_path, "fraud_labels"))
    assert os.path.exists(os.path.join(staged_path, "exchange_rates"))
    
    # Assert DQ report is written
    dq_report_path = os.path.join(output_path, "data_quality", "stage1_dq_report")
    assert os.path.exists(dq_report_path)
    
    # Assert clean transaction count
    df_txns = spark.read.parquet(os.path.join(staged_path, "transactions"))
    assert df_txns.count() == 30
    
    # Assert DQ check count
    df_dq = spark.read.parquet(dq_report_path)
    assert df_dq.count() > 0

def test_quarantine_captures_bad_records(spark, tmp_path):
    """Verifies that records failing critical DQ checks are routed to respective quarantine subfolders."""
    temp_dir = str(tmp_path)
    temp_raw = os.path.join(temp_dir, "raw")
    temp_staged = os.path.join(temp_dir, "staged")
    temp_output = os.path.join(temp_dir, "output")
    temp_quarantine = os.path.join(temp_dir, "quarantine")
    
    # Create raw structure
    os.makedirs(os.path.join(temp_raw, "transactions", "2024-01-15"))
    os.makedirs(os.path.join(temp_raw, "merchants"))
    os.makedirs(os.path.join(temp_raw, "users"))
    os.makedirs(os.path.join(temp_raw, "device_fingerprints"))
    os.makedirs(os.path.join(temp_raw, "fraud_labels"))
    os.makedirs(os.path.join(temp_raw, "exchange_rates"))
    
    # Write transactions JSON line by line (clean, null txn_id, invalid currency, duplicate txn_id)
    txns_data = [
        {"txn_id": "TXN-GOOD-1", "user_id": "USR-001", "merchant_id": "MER-001", "txn_type": "payment", "amount": 100.0, "currency": "USD", "txn_timestamp": "2024-01-15T10:00:00Z", "source_country": "US", "dest_country": "US", "channel": "web", "device_id": "DEV-001", "payment_method": {"type": "card"}, "metadata": {}, "status": "completed", "created_at": "2024-01-15T10:00:00Z"},
        {"txn_id": None, "user_id": "USR-001", "merchant_id": "MER-001", "txn_type": "payment", "amount": 100.0, "currency": "USD", "txn_timestamp": "2024-01-15T10:01:00Z", "source_country": "US", "dest_country": "US", "channel": "web", "device_id": "DEV-001", "payment_method": {"type": "card"}, "metadata": {}, "status": "completed", "created_at": "2024-01-15T10:01:00Z"},
        {"txn_id": "TXN-BAD-CURR", "user_id": "USR-001", "merchant_id": "MER-001", "txn_type": "payment", "amount": 100.0, "currency": "INVALID", "txn_timestamp": "2024-01-15T10:02:00Z", "source_country": "US", "dest_country": "US", "channel": "web", "device_id": "DEV-001", "payment_method": {"type": "card"}, "metadata": {}, "status": "completed", "created_at": "2024-01-15T10:02:00Z"},
        {"txn_id": "TXN-GOOD-1", "user_id": "USR-001", "merchant_id": "MER-001", "txn_type": "payment", "amount": 100.0, "currency": "USD", "txn_timestamp": "2024-01-15T10:03:00Z", "source_country": "US", "dest_country": "US", "channel": "web", "device_id": "DEV-001", "payment_method": {"type": "card"}, "metadata": {}, "status": "completed", "created_at": "2024-01-15T10:03:00Z"}
    ]
    with open(os.path.join(temp_raw, "transactions", "2024-01-15", "transactions.json"), "w") as f:
        for txn in txns_data:
            f.write(json.dumps(txn) + "\n")
            
    # Write mock data for other dependencies
    with open(os.path.join(temp_raw, "merchants", "merchants.csv"), "w") as f:
        f.write("merchant_id,merchant_name,mcc_code,risk_category,onboarding_date,country,is_verified,valid_from,valid_to,is_current\n")
        f.write("MER-001,Merchant One,5732,low,2022-01-15,US,true,2022-01-15T00:00:00Z,,true\n")
    with open(os.path.join(temp_raw, "users", "users.json"), "w") as f:
        f.write(json.dumps({"user_id": "USR-001", "email_hash": "a1b2", "phone_country_code": "+1", "registration_date": "2021-03-15", "kyc_level": "full", "risk_score": 120, "account_status": "active", "user_country": "US", "valid_from": "2021-03-15T00:00:00Z", "valid_to": None, "is_current": True}) + "\n")
    with open(os.path.join(temp_raw, "device_fingerprints", "devices.json"), "w") as f:
        f.write(json.dumps({"device_id": "DEV-001", "device_type": "mobile", "os": "iOS", "os_version": "17.2", "browser": None, "screen_resolution": "1170x2532", "timezone_offset": -300, "language": "en-US", "is_emulator": False, "is_rooted": False, "first_seen": "2021-03-15T10:00:00Z", "last_seen": "2024-01-16T20:00:00Z", "user_ids": ["USR-001"]}) + "\n")
    with open(os.path.join(temp_raw, "fraud_labels", "fraud_labels.csv"), "w") as f:
        f.write("txn_id,label,fraud_type,label_source,label_date,reviewer_id\n")
    with open(os.path.join(temp_raw, "exchange_rates", "exchange_rates.csv"), "w") as f:
        f.write("rate_date,rate_hour,from_currency,to_currency,exchange_rate,source\n")
        f.write("2024-01-15,0,EUR,USD,1.0875,reuters\n")
        
    temp_config = {
        "mode": "local",
        "paths": {
            "raw": temp_raw,
            "staged": temp_staged,
            "output": temp_output,
            "quarantine": temp_quarantine
        }
    }
    
    # Run the stage
    run_stage_1(spark, temp_raw, temp_staged, temp_config)
    
    # 1. Clean transactions
    df_clean = spark.read.parquet(os.path.join(temp_staged, "transactions"))
    assert df_clean.count() == 1
    assert df_clean.first()["txn_id"] == "TXN-GOOD-1"
    
    # 2. Null keys quarantine
    df_null = spark.read.parquet(os.path.join(temp_quarantine, "null_keys"))
    assert df_null.count() == 1
    assert df_null.first()["user_id"] == "USR-001"
    
    # 3. Invalid currency quarantine
    df_curr = spark.read.parquet(os.path.join(temp_quarantine, "invalid_currency"))
    assert df_curr.count() == 1
    assert df_curr.first()["txn_id"] == "TXN-BAD-CURR"
    
    # 4. Duplicate txns quarantine
    df_dup = spark.read.parquet(os.path.join(temp_quarantine, "duplicate_txns"))
    assert df_dup.count() == 1
    assert df_dup.first()["txn_id"] == "TXN-GOOD-1"

def test_idempotent_rerun(spark, tmp_path):
    """Verifies that running stage 1 twice is idempotent and does not accumulate duplicates in staged tables."""
    cfg = get_config("local")
    raw_path = cfg["paths"]["raw"]
    
    temp_staged = os.path.join(str(tmp_path), "staged")
    temp_output = os.path.join(str(tmp_path), "output")
    temp_quarantine = os.path.join(str(tmp_path), "quarantine")
    
    temp_config = {
        "mode": "local",
        "paths": {
            "raw": raw_path,
            "staged": temp_staged,
            "output": temp_output,
            "quarantine": temp_quarantine
        }
    }
    
    # Run first time
    run_stage_1(spark, raw_path, temp_staged, temp_config)
    count_1 = spark.read.parquet(os.path.join(temp_staged, "transactions")).count()
    
    # Run second time
    run_stage_1(spark, raw_path, temp_staged, temp_config)
    count_2 = spark.read.parquet(os.path.join(temp_staged, "transactions")).count()
    
    assert count_1 == count_2


def test_staged_output_written(spark, tmp_path):
    """Verifies that all 6 staged Parquet directories are created after running Stage 1."""
    cfg = get_config("local")
    raw_path = cfg["paths"]["raw"]

    temp_staged = os.path.join(str(tmp_path), "staged")
    temp_output = os.path.join(str(tmp_path), "output")
    temp_quarantine = os.path.join(str(tmp_path), "quarantine")

    temp_config = {
        "mode": "local",
        "paths": {
            "raw": raw_path,
            "staged": temp_staged,
            "output": temp_output,
            "quarantine": temp_quarantine
        }
    }

    run_stage_1(spark, raw_path, temp_staged, temp_config)

    # All 6 staged directories must exist with Parquet data
    expected_dirs = ["transactions", "merchants", "users", "devices", "fraud_labels", "exchange_rates"]
    for d in expected_dirs:
        staged_dir = os.path.join(temp_staged, d)
        assert os.path.exists(staged_dir), f"Staged directory missing: {d}"
        # Each should contain at least one parquet file
        parquet_files = [f for f in os.listdir(staged_dir) if f.endswith(".parquet") or os.path.isdir(os.path.join(staged_dir, f))]
        assert len(parquet_files) > 0, f"No Parquet files in staged/{d}"


def test_dq_report_generated(spark, tmp_path):
    """Verifies that the DQ report Parquet is generated with all expected columns."""
    cfg = get_config("local")
    raw_path = cfg["paths"]["raw"]

    temp_staged = os.path.join(str(tmp_path), "staged")
    temp_output = os.path.join(str(tmp_path), "output")
    temp_quarantine = os.path.join(str(tmp_path), "quarantine")

    temp_config = {
        "mode": "local",
        "paths": {
            "raw": raw_path,
            "staged": temp_staged,
            "output": temp_output,
            "quarantine": temp_quarantine
        }
    }

    run_stage_1(spark, raw_path, temp_staged, temp_config)

    dq_report_path = os.path.join(temp_output, "data_quality", "stage1_dq_report")
    assert os.path.exists(dq_report_path), "DQ report directory missing"

    df_dq = spark.read.parquet(dq_report_path)
    assert df_dq.count() > 0, "DQ report is empty"

    # Verify all expected columns are present
    expected_columns = {"check_name", "source_table", "records_checked", "records_failed",
                        "pass_rate", "threshold", "status", "run_timestamp"}
    actual_columns = set(df_dq.columns)
    assert expected_columns.issubset(actual_columns), f"Missing columns: {expected_columns - actual_columns}"

