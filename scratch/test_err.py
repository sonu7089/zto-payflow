import os
import sys

# Add project root to python path
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from src.lib.utils import get_spark_session, get_config
from src.jobs.stage1_ingestion import run_stage_1
from src.jobs.stage2_dimensions import run_stage_2
from src.jobs.stage3_enrichment import run_stage_3
from src.jobs.stage4_features import run_stage_4
from src.jobs.stage5_aggregation import run_stage_5
from src.jobs.stage6_output import run_stage_6

def main():
    spark = get_spark_session(app_name="debug")
    temp_dir = "./output/test_err_temp"
    if os.path.exists(temp_dir):
        import shutil
        shutil.rmtree(temp_dir)
        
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
    
    print("Running stage 1...")
    run_stage_1(spark, raw_path, staged_path, temp_cfg)
    print("Running stage 2...")
    run_stage_2(spark, staged_path, output_path, temp_cfg)
    print("Running stage 3...")
    run_stage_3(spark, staged_path, output_path, temp_cfg)
    print("Running stage 4...")
    run_stage_4(spark, staged_path, output_path, temp_cfg)
    print("Running stage 5...")
    run_stage_5(spark, output_path, output_path, temp_cfg)
    print("Running stage 6...")
    enriched_txn_path = os.path.join(output_path, "enriched_transactions").replace("\\", "/")
    run_stage_6(spark, enriched_txn_path, output_path, temp_cfg)
    print("Done successfully!")

if __name__ == "__main__":
    main()
