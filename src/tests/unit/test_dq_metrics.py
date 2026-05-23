import os
import pytest
from datetime import datetime, timezone
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, DoubleType, TimestampType
)
from src.jobs.stage6_output import consolidate_dq_metrics, write_dq_summary_csv

@pytest.fixture
def mock_dq_reports_dir(spark, tmp_path):
    """Creates a temporary output directory containing mock DQ report parquet files for stage1 and stage2."""
    output_dir = str(tmp_path)
    
    schema = StructType([
        StructField("check_name", StringType(), False),
        StructField("source_table", StringType(), False),
        StructField("records_checked", LongType(), False),
        StructField("records_failed", LongType(), False),
        StructField("pass_rate", DoubleType(), False),
        StructField("threshold", DoubleType(), False),
        StructField("status", StringType(), False),
        StructField("run_timestamp", TimestampType(), False)
    ])
    
    run_ts = datetime.now(timezone.utc)
    
    # Stage 1 Mock DQ Data
    stage1_data = [
        ("completeness_check", "raw_transactions", 100, 2, 0.98, 0.95, "PASS", run_ts),
        ("freshness_check", "raw_transactions", 1, 0, 1.0, 1.0, "PASS", run_ts)
    ]
    
    # Stage 2 Mock DQ Data
    stage2_data = [
        ("referential_integrity", "staged_transactions", 98, 5, 0.9489, 0.95, "FAIL", run_ts)
    ]
    
    # Write as Parquet
    stage1_df = spark.createDataFrame(stage1_data, schema=schema)
    stage2_df = spark.createDataFrame(stage2_data, schema=schema)
    
    stage1_path = os.path.join(output_dir, "data_quality", "stage1_dq_report")
    stage2_path = os.path.join(output_dir, "data_quality", "stage2_dq_report")
    
    stage1_df.write.parquet(stage1_path)
    stage2_df.write.parquet(stage2_path)
    
    return output_dir

def test_consolidation_combines_all_stages(spark, mock_dq_reports_dir):
    consolidated_df = consolidate_dq_metrics(spark, mock_dq_reports_dir)
    assert consolidated_df is not None
    assert consolidated_df.count() == 3
    
    # Check that both stage1 and stage2 checks are present
    check_names = [r["check_name"] for r in consolidated_df.select("check_name").collect()]
    assert "completeness_check" in check_names
    assert "referential_integrity" in check_names

def test_summary_csv_creation(spark, mock_dq_reports_dir, tmp_path):
    consolidated_df = consolidate_dq_metrics(spark, mock_dq_reports_dir)
    csv_path = os.path.join(str(tmp_path), "compliance", "data_quality_summary.csv")
    
    write_dq_summary_csv(consolidated_df, csv_path)
    
    assert os.path.exists(csv_path)
    with open(csv_path, mode="r", encoding="utf-8") as f:
        content = f.read()
        
    # Verify CSV headers and content
    assert "check_name,source_table,records_checked,records_failed,pass_rate,threshold,status" in content
    assert "completeness_check" in content
    assert "referential_integrity" in content
    assert "0.9489" in content

def test_freshness_metrics_extracted(spark, mock_dq_reports_dir):
    consolidated_df = consolidate_dq_metrics(spark, mock_dq_reports_dir)
    freshness_row = consolidated_df.filter(consolidated_df.check_name == "freshness_check").first()
    assert freshness_row is not None
    assert freshness_row["source_table"] == "raw_transactions"
    assert freshness_row["status"] == "PASS"
