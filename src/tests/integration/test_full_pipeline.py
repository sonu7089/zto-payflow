import os
import shutil
import time
import pytest
from src.lib.utils import get_config
from src.jobs.stage1_ingestion import run_stage_1
from src.jobs.stage2_dimensions import run_stage_2
from src.jobs.stage3_enrichment import run_stage_3
from src.jobs.stage4_features import run_stage_4
from src.jobs.stage5_aggregation import run_stage_5
from src.jobs.stage6_output import run_stage_6

@pytest.fixture(scope="module")
def pipeline_run(spark, tmp_path_factory):
    temp_dir = str(tmp_path_factory.mktemp("full_pipeline_run"))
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
    
    start_time = time.time()
    # Run Stages 1-4
    run_stage_1(spark, raw_path, staged_path, temp_cfg)
    run_stage_2(spark, staged_path, output_path, temp_cfg)
    run_stage_3(spark, staged_path, output_path, temp_cfg)
    run_stage_4(spark, staged_path, output_path, temp_cfg)
    
    # Run Stage 5 (Aggregations)
    run_stage_5(spark, output_path, output_path, temp_cfg)
    
    # Run Stage 6 (Compliance & Output)
    enriched_txn_path = os.path.join(output_path, "enriched_transactions").replace("\\", "/")
    run_stage_6(spark, enriched_txn_path, output_path, temp_cfg)
    
    elapsed_time = time.time() - start_time
    
    return {
        "cfg": temp_cfg,
        "elapsed_time": elapsed_time,
        "staged_path": staged_path,
        "output_path": output_path,
        "quarantine_path": quarantine_path
    }

def test_end_to_end_pipeline(pipeline_run):
    # Verify outputs are generated
    out_dir = pipeline_run["output_path"]
    assert os.path.isdir(os.path.join(out_dir, "enriched_transactions"))
    assert os.path.isdir(os.path.join(out_dir, "user_daily_agg"))
    assert os.path.isdir(os.path.join(out_dir, "merchant_daily_agg"))
    assert os.path.isdir(os.path.join(out_dir, "fraud_analytics"))
    assert os.path.isdir(os.path.join(out_dir, "compliance", "aml_suspicious_activity"))
    assert os.path.isdir(os.path.join(out_dir, "compliance", "data_quality_metrics"))

def test_output_enriched_transactions_complete(spark, pipeline_run):
    path = os.path.join(pipeline_run["output_path"], "enriched_transactions").replace("\\", "/")
    df = spark.read.parquet(path)
    # The sample transaction set has exactly 30 transactions
    assert df.count() == 30
    # Check that key features exist
    cols = df.columns
    assert "txn_amount_24h" in cols
    assert "cross_border_flag" in cols
    assert "amount_vs_avg_30d" in cols

def test_output_user_daily_agg_complete(spark, pipeline_run):
    path = os.path.join(pipeline_run["output_path"], "user_daily_agg").replace("\\", "/")
    df = spark.read.parquet(path)
    assert df.count() > 0
    # Ensure columns
    assert "total_amount_usd" in df.columns

def test_output_merchant_daily_agg_complete(spark, pipeline_run):
    path = os.path.join(pipeline_run["output_path"], "merchant_daily_agg").replace("\\", "/")
    df = spark.read.parquet(path)
    assert df.count() > 0
    assert "chargeback_rate" in df.columns

def test_output_fraud_analytics(spark, pipeline_run):
    path = os.path.join(pipeline_run["output_path"], "fraud_analytics").replace("\\", "/")
    df = spark.read.parquet(path)
    assert df.count() > 0
    assert "fraud_label" in df.columns

def test_output_compliance_aml(spark, pipeline_run):
    path = os.path.join(pipeline_run["output_path"], "compliance", "aml_suspicious_activity").replace("\\", "/")
    df = spark.read.parquet(path)
    assert df.count() > 0
    assert "alert_type" in df.columns

def test_output_data_quality_metrics(spark, pipeline_run):
    path = os.path.join(pipeline_run["output_path"], "compliance", "data_quality_metrics").replace("\\", "/")
    df = spark.read.parquet(path)
    assert df.count() > 0

def test_output_partitioning(pipeline_run):
    # Verify directory structure partitions
    out_dir = pipeline_run["output_path"]
    
    # Enriched transactions should have partitioned subfolders: txn_date=...
    et_dir = os.path.join(out_dir, "enriched_transactions")
    subfolders = os.listdir(et_dir)
    assert any(s.startswith("txn_date=") for s in subfolders)

def test_pipeline_under_4_hours_sla(pipeline_run):
    # 4 hours is 14400 seconds
    assert pipeline_run["elapsed_time"] < 14400

def test_pipeline_idempotent(spark, pipeline_run, tmp_path):
    # Running it again should produce the same results
    # Let's run stage 6 again in a new folder to make sure it runs and doesn't fail
    stage6_out = os.path.join(str(tmp_path), "stage6_out").replace("\\", "/")
    temp_cfg = pipeline_run["cfg"].copy()
    temp_cfg["paths"]["output"] = stage6_out
    
    enriched_txn_path = os.path.join(pipeline_run["output_path"], "enriched_transactions").replace("\\", "/")
    run_stage_6(spark, enriched_txn_path, stage6_out, temp_cfg)
    
    # Read outputs and compare count
    p1 = os.path.join(pipeline_run["output_path"], "compliance", "aml_suspicious_activity").replace("\\", "/")
    p2 = os.path.join(stage6_out, "compliance", "aml_suspicious_activity").replace("\\", "/")
    df1 = spark.read.parquet(p1)
    df2 = spark.read.parquet(p2)
    assert df1.count() == df2.count()
