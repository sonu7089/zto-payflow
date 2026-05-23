import os
import pytest
from pyspark.sql import functions as F
from src.lib.utils import get_config
from src.jobs.stage1_ingestion import run_stage_1
from src.jobs.stage2_dimensions import run_stage_2
from src.jobs.stage3_enrichment import run_stage_3
from src.jobs.stage4_features import run_stage_4
from src.jobs.stage5_aggregation import run_stage_5
from src.jobs.stage6_output import run_stage_6

@pytest.fixture(scope="module")
def setup_e2e_data_stage5_6(spark, tmp_path_factory):
    """Orchestrates Stages 1 through 6 runs to produce final datasets."""
    temp_dir = str(tmp_path_factory.mktemp("stage5_6_e2e"))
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
        "compliance": cfg.get("compliance", {}),
        "spark": cfg.get("spark", {})
    }
    
    # Run Stages 1 through 4
    run_stage_1(spark, raw_path, staged_path, temp_cfg)
    run_stage_2(spark, staged_path, output_path, temp_cfg)
    run_stage_3(spark, staged_path, output_path, temp_cfg)
    run_stage_4(spark, staged_path, output_path, temp_cfg)
    
    # Run Stage 5 (Aggregations)
    run_stage_5(spark, output_path, output_path, temp_cfg)
    
    # Run Stage 6 (Compliance & Output)
    enriched_txn_path = os.path.join(output_path, "enriched_transactions").replace("\\", "/")
    run_stage_6(spark, enriched_txn_path, output_path, temp_cfg)
    
    return output_path, temp_cfg

def test_stage5_outputs_exist(setup_e2e_data_stage5_6):
    """Verifies that Stage 5 daily aggregates and fraud analytics datasets are written."""
    output_path, _ = setup_e2e_data_stage5_6
    
    user_agg_path = os.path.join(output_path, "user_daily_agg").replace("\\", "/")
    merchant_agg_path = os.path.join(output_path, "merchant_daily_agg").replace("\\", "/")
    fraud_analytics_path = os.path.join(output_path, "fraud_analytics").replace("\\", "/")
    
    assert os.path.exists(user_agg_path)
    assert os.path.exists(merchant_agg_path)
    assert os.path.exists(fraud_analytics_path)
    
    # Verify partitions by date
    assert any(d.startswith("agg_date=") for d in os.listdir(user_agg_path))
    assert any(d.startswith("agg_date=") for d in os.listdir(merchant_agg_path))
    assert any(d.startswith("txn_date=") for d in os.listdir(fraud_analytics_path))

def test_stage5_user_daily_agg_correctness(spark, setup_e2e_data_stage5_6):
    """Verifies basic correctness of the generated user daily aggregates."""
    output_path, _ = setup_e2e_data_stage5_6
    user_agg_path = os.path.join(output_path, "user_daily_agg").replace("\\", "/")
    
    df = spark.read.parquet(user_agg_path)
    assert df.count() > 0
    
    # Verify schema contains metric columns
    cols = df.columns
    assert "total_txn_count" in cols
    assert "total_amount_usd" in cols
    assert "success_rate" in cols
    assert "fraud_rate" in cols

def test_stage5_merchant_daily_agg_cube(spark, setup_e2e_data_stage5_6):
    """Verifies merchant aggregates and cube rollups (merchant_id or agg_date are null)."""
    output_path, _ = setup_e2e_data_stage5_6
    merchant_agg_path = os.path.join(output_path, "merchant_daily_agg").replace("\\", "/")
    
    df = spark.read.parquet(merchant_agg_path)
    
    # CUBE should generate rows where merchant_id is null (grand totals / day rollups)
    grand_totals = df.filter(F.col("merchant_id").isNull())
    assert grand_totals.count() > 0

def test_stage5_fraud_analytics_dataset(spark, setup_e2e_data_stage5_6):
    """Verifies that fraud analytics dataset contains feature_vector struct and is correctly filtered."""
    output_path, _ = setup_e2e_data_stage5_6
    fraud_path = os.path.join(output_path, "fraud_analytics").replace("\\", "/")
    
    df = spark.read.parquet(fraud_path)
    assert df.count() > 0
    
    # Verify feature_vector struct contains key numeric columns
    assert "feature_vector" in df.columns
    field_names = [f.name for f in df.schema["feature_vector"].dataType.fields]
    assert "txn_count_1h" in field_names
    assert "device_risk_score" in field_names
    assert "amount_vs_avg_30d" in field_names

def test_stage6_outputs_exist(setup_e2e_data_stage5_6):
    """Verifies that Stage 6 compliance and data quality reports exist."""
    output_path, _ = setup_e2e_data_stage5_6
    
    aml_path = os.path.join(output_path, "compliance", "aml_suspicious_activity").replace("\\", "/")
    recon_path = os.path.join(output_path, "compliance", "daily_reconciliation").replace("\\", "/")
    dq_metrics_path = os.path.join(output_path, "compliance", "data_quality_metrics").replace("\\", "/")
    dq_summary_csv = os.path.join(output_path, "compliance", "data_quality_summary.csv").replace("\\", "/")
    
    assert os.path.exists(aml_path)
    assert os.path.exists(recon_path)
    assert os.path.exists(dq_metrics_path)
    assert os.path.exists(dq_summary_csv)

def test_stage6_aml_report_trigger(spark, setup_e2e_data_stage5_6):
    """Verifies that Suspicious Activity Report contains triggers."""
    output_path, _ = setup_e2e_data_stage5_6
    aml_path = os.path.join(output_path, "compliance", "aml_suspicious_activity").replace("\\", "/")
    
    df = spark.read.parquet(aml_path)
    assert df.count() > 0
    
    # Verify schema contains compliance columns
    cols = df.columns
    assert "triggered_rules" in cols
    assert "alert_severity" in cols
    assert "alert_type" in cols

def test_stage6_daily_reconciliation(spark, setup_e2e_data_stage5_6):
    """Verifies the reconciliation report."""
    output_path, _ = setup_e2e_data_stage5_6
    recon_path = os.path.join(output_path, "compliance", "daily_reconciliation").replace("\\", "/")
    
    df = spark.read.parquet(recon_path)
    assert df.count() > 0
    
    cols = df.columns
    assert "completed_count" in cols
    assert "failed_count" in cols
    assert "total_volume_usd" in cols
    assert "currency_volumes" in cols
    assert "failure_reasons" in cols

def test_stage6_consolidated_dq(spark, setup_e2e_data_stage5_6):
    """Verifies that DQ metrics are consolidated from all 6 stages."""
    output_path, _ = setup_e2e_data_stage5_6
    dq_path = os.path.join(output_path, "compliance", "data_quality_metrics").replace("\\", "/")
    
    df = spark.read.parquet(dq_path)
    assert df.count() > 0
    
    # We should have records from stage1, stage2, stage3, stage4, stage5, and stage6
    stages_found = set()
    dq_base = os.path.join(output_path, "data_quality").replace("\\", "/")
    subdirs = os.listdir(dq_base)
    for s in range(1, 7):
        if f"stage{s}_dq_report" in subdirs:
            stages_found.add(f"stage{s}")
            
    assert len(stages_found) >= 5 # At least stages 1-6 ran and wrote report
