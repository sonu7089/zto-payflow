import os
import pytest
from src.lib.utils import get_config
from src.jobs.stage1_ingestion import run_stage_1
from src.jobs.stage2_dimensions import run_stage_2
from src.jobs.stage3_enrichment import run_stage_3
from src.jobs.stage4_features import run_stage_4

def load_query(q_name: str) -> str:
    queries_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..", "analysis", "queries"))
    q_path = os.path.join(queries_dir, q_name)
    with open(q_path, "r", encoding="utf-8") as f:
        query_str = f.read()
    
    # Spark SQL adjustments
    if "INTERVAL '24' HOUR PRECEDING" in query_str:
        query_str = query_str.replace("INTERVAL '24' HOUR PRECEDING", "INTERVAL 24 HOURS PRECEDING")
    if "INTERVAL '5' MINUTE PRECEDING" in query_str:
        query_str = query_str.replace("INTERVAL '5' MINUTE PRECEDING", "INTERVAL 5 MINUTES PRECEDING")
    return query_str

@pytest.fixture(scope="module")
def sql_test_env(spark, tmp_path_factory):
    """Prepares the temp views for query testing by running stages 1-4."""
    temp_dir = str(tmp_path_factory.mktemp("sql_test_env"))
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
    
    # Run Stages 1-4
    run_stage_1(spark, raw_path, staged_path, temp_cfg)
    run_stage_2(spark, staged_path, output_path, temp_cfg)
    run_stage_3(spark, staged_path, output_path, temp_cfg)
    run_stage_4(spark, staged_path, output_path, temp_cfg)
    
    # Register views
    enriched_df = spark.read.parquet(os.path.join(output_path, "enriched_transactions").replace("\\", "/"))
    fraud_labels_df = spark.read.parquet(os.path.join(staged_path, "fraud_labels").replace("\\", "/"))
    
    enriched_df.createOrReplaceTempView("enriched_transactions")
    fraud_labels_df.createOrReplaceTempView("fraud_labels")
    
    return temp_cfg

def test_q01_returns_results(spark, sql_test_env):
    query = load_query("q01_daily_volume.sql")
    res = spark.sql(query).collect()
    assert len(res) > 0

def test_q01_dod_change_calculated(spark, sql_test_env):
    query = load_query("q01_daily_volume.sql")
    res = spark.sql(query).collect()
    # On day 2, dod_pct_change should be non-null and equal to 0.00
    if len(res) > 1:
        assert res[1]["dod_pct_change"] is not None
        assert float(res[1]["dod_pct_change"]) == 0.0

def test_q02_pivot_all_channels(spark, sql_test_env):
    query = load_query("q02_payment_channel_pivot.sql")
    res = spark.sql(query).collect()
    assert len(res) > 0
    # Columns checking
    cols = [r for r in res]
    assert any(c["payment_method_type"] == "card" for c in cols)

def test_q03_top_corridors(spark, sql_test_env):
    query = load_query("q03_geographic_flow.sql")
    res = spark.sql(query).collect()
    assert len(res) > 0
    # Top corridor should be US->MX
    assert res[0]["source_country"] == "US"
    assert res[0]["dest_country"] == "MX"

def test_q05_segmentation_complete(spark, sql_test_env):
    query = load_query("q05_user_segmentation.sql")
    res = spark.sql(query).collect()
    assert len(res) > 0
    segments = [r["segment"] for r in res]
    assert "Occasional" in segments or "One-time" in segments

def test_q07_cross_border_domestic_split(spark, sql_test_env):
    query = load_query("q07_cross_border.sql")
    res = spark.sql(query).collect()
    categories = [r["txn_type_geo"] for r in res]
    assert "Domestic" in categories
    assert "Cross-Border" in categories

def test_q10_fraud_vs_nonfraud(spark, sql_test_env):
    query = load_query("q10_feature_correlation.sql")
    res = spark.sql(query).collect()
    labels = [r["fraud_label"] for r in res]
    assert "fraud" in labels
    assert "not_fraud" in labels

def test_q11_structuring_query_runs(spark, sql_test_env):
    query = load_query("q11_structuring.sql")
    res = spark.sql(query).collect()
    assert len(res) > 0
    assert res[0]["user_id"] == "USR-004"

def test_q12_high_risk_corridor(spark, sql_test_env):
    query = load_query("q12_high_risk_corridors.sql")
    res = spark.sql(query).collect()
    assert len(res) > 0
    import datetime
    assert res[0]["txn_date"] == datetime.date(2024, 1, 16)

