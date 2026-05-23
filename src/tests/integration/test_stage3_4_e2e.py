import os
import pytest
from pyspark.sql import functions as F
from src.lib.utils import get_config
from src.jobs.stage1_ingestion import run_stage_1
from src.jobs.stage2_dimensions import run_stage_2
from src.jobs.stage3_enrichment import run_stage_3
from src.jobs.stage4_features import run_stage_4

@pytest.fixture(scope="module")
def setup_e2e_data(spark, tmp_path_factory):
    """Orchestrates Stage 1, 2, 3, and 4 runs to produce final featured output."""
    temp_dir = str(tmp_path_factory.mktemp("stage3_4_e2e"))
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
        "features": cfg.get("features", {}),
        "spark": cfg.get("spark", {})
    }
    
    # Run Stages 1 through 4
    run_stage_1(spark, raw_path, staged_path, temp_cfg)
    run_stage_2(spark, staged_path, output_path, temp_cfg)
    run_stage_3(spark, staged_path, output_path, temp_cfg)
    run_stage_4(spark, staged_path, output_path, temp_cfg)
    
    return output_path, temp_cfg

def test_enriched_output_schema(spark, setup_e2e_data):
    """Verifies that the final output DataFrame contains all expected features."""
    output_path, _ = setup_e2e_data
    final_path = os.path.join(output_path, "enriched_transactions").replace("\\", "/")
    
    df = spark.read.parquet(final_path)
    cols = df.columns
    
    # Check original/stage3 columns
    assert "txn_id" in cols
    assert "amount_usd" in cols
    assert "merchant_name" in cols
    assert "user_kyc_level" in cols
    assert "device_risk_score" in cols
    
    # Check Phase 3 features
    # Velocity features
    assert "txn_count_1h" in cols
    assert "txn_count_24h" in cols
    assert "txn_count_7d" in cols
    assert "txn_amount_1h" in cols
    assert "txn_amount_24h" in cols
    assert "unique_merchants_24h" in cols
    assert "unique_countries_24h" in cols
    assert "unique_devices_7d" in cols
    
    # Behavioral features
    assert "is_new_merchant" in cols
    assert "is_new_device" in cols
    assert "is_new_country" in cols
    assert "time_since_last_txn" in cols
    assert "amount_vs_avg_30d" in cols
    assert "is_round_amount" in cols
    
    # Risk features
    assert "merchant_risk_score" in cols
    assert "high_risk_mcc" in cols
    assert "cross_border_flag" in cols

def test_enriched_output_partitioned(setup_e2e_data):
    """Verifies that the final output is partitioned by txn_date and source_country."""
    output_path, _ = setup_e2e_data
    final_path = os.path.join(output_path, "enriched_transactions").replace("\\", "/")
    
    # Check that directories partitioned by txn_date exist
    assert os.path.exists(final_path)
    subdirs = os.listdir(final_path)
    
    # There should be partition folders starting with txn_date=
    partition_dirs = [d for d in subdirs if d.startswith("txn_date=")]
    assert len(partition_dirs) > 0
    
    # Under those, there should be source_country= folders
    some_date_dir = os.path.join(final_path, partition_dirs[0])
    country_subdirs = os.listdir(some_date_dir)
    country_partition_dirs = [d for d in country_subdirs if d.startswith("source_country=")]
    assert len(country_partition_dirs) > 0

def test_all_transactions_have_features(spark, setup_e2e_data):
    """Ensures all 30 transactions are present in final output."""
    output_path, _ = setup_e2e_data
    final_path = os.path.join(output_path, "enriched_transactions").replace("\\", "/")
    
    df = spark.read.parquet(final_path)
    assert df.count() == 30

def test_no_feature_is_all_null(spark, setup_e2e_data):
    """Ensures each feature column contains at least some non-null values."""
    output_path, _ = setup_e2e_data
    final_path = os.path.join(output_path, "enriched_transactions").replace("\\", "/")
    
    df = spark.read.parquet(final_path)
    total_rows = df.count()
    
    feature_cols = [
        "txn_count_1h", "txn_count_24h", "txn_count_7d",
        "txn_amount_1h", "txn_amount_24h",
        "unique_merchants_24h", "unique_countries_24h", "unique_devices_7d",
        "is_new_merchant", "is_new_device", "is_new_country",
        "time_since_last_txn", "amount_vs_avg_30d", "is_round_amount",
        "merchant_risk_score", "high_risk_mcc"
    ]
    
    for col in feature_cols:
        null_count = df.filter(F.col(col).isNull()).count()
        assert null_count < total_rows, f"Feature column '{col}' is all null."

def test_velocity_monotonicity(spark, setup_e2e_data):
    """Asserts that txn_count_1h <= txn_count_24h <= txn_count_7d for all transactions."""
    output_path, _ = setup_e2e_data
    final_path = os.path.join(output_path, "enriched_transactions").replace("\\", "/")
    
    df = spark.read.parquet(final_path)
    
    violations = df.filter(
        (F.col("txn_count_1h") > F.col("txn_count_24h")) |
        (F.col("txn_count_24h") > F.col("txn_count_7d"))
    )
    assert violations.count() == 0, "Velocity monotonicity violated!"

def test_amount_usd_positive_for_payments(spark, setup_e2e_data):
    """Verifies that all transactions of type 'payment' have a positive amount_usd."""
    output_path, _ = setup_e2e_data
    final_path = os.path.join(output_path, "enriched_transactions").replace("\\", "/")
    
    df = spark.read.parquet(final_path)
    
    invalid_payments = df.filter((F.col("txn_type") == "payment") & (F.col("amount_usd") <= 0))
    assert invalid_payments.count() == 0

def test_fraud_labels_joined(spark, setup_e2e_data):
    """Verifies that known fraud labels are joined correctly in the final output."""
    output_path, _ = setup_e2e_data
    final_path = os.path.join(output_path, "enriched_transactions").replace("\\", "/")
    
    df = spark.read.parquet(final_path)
    
    # Check TXN-20240115-005 which is fraud in sample_data
    row = df.filter("txn_id = 'TXN-20240115-005'").first()
    assert row is not None
    assert row["fraud_label"] == "fraud"
    assert row["fraud_type"] == "account_takeover"
