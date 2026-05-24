import os
import sys
import csv

# Add project root to python path to ensure src modules can be imported
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from pyspark.sql import SparkSession
from src.lib.utils import get_spark_session, get_config
from src.jobs.stage1_ingestion import run_stage_1
from src.jobs.stage2_dimensions import run_stage_2
from src.jobs.stage3_enrichment import run_stage_3
from src.jobs.stage4_features import run_stage_4
from src.jobs.stage5_aggregation import run_stage_5
from src.jobs.stage6_output import run_stage_6


def main():
    # 1. Initialize Spark Session
    spark = get_spark_session("Run-Queries-Analytics")
    spark.sql("set spark.sql.session.timeZone=UTC")
    
    # 2. Get local configuration
    cfg = get_config("local")
    raw_path = cfg["paths"]["raw"]
    staged_path = cfg["paths"]["staged"]
    output_path = cfg["paths"]["output"]
    
    print("Running Pipeline Stages to populate output directory...")
    # 3. Run Pipeline Stages
    run_stage_1(spark, raw_path, staged_path, cfg)
    run_stage_2(spark, staged_path, output_path, cfg)
    run_stage_3(spark, staged_path, output_path, cfg)
    run_stage_4(spark, staged_path, output_path, cfg)
    run_stage_5(spark, output_path, output_path, cfg)
    run_stage_6(spark, os.path.join(output_path, "enriched_transactions").replace("\\", "/"), output_path, cfg)
    
    # 4. Read generated outputs for analysis
    enriched_txn_path = os.path.join(output_path, "enriched_transactions").replace("\\", "/")
    fraud_labels_path = os.path.join(staged_path, "fraud_labels").replace("\\", "/")
    
    print(f"Loading tables from {enriched_txn_path} and {fraud_labels_path}...")
    enriched_df = spark.read.parquet(enriched_txn_path)
    fraud_labels_df = spark.read.parquet(fraud_labels_path)
    
    # 5. Register Temporary Views
    enriched_df.createOrReplaceTempView("enriched_transactions")
    fraud_labels_df.createOrReplaceTempView("fraud_labels")
    
    # Let's inspect the files in analysis/queries
    queries_dir = os.path.abspath("analysis/queries")
    results_dir = os.path.abspath("analysis/results")
    os.makedirs(results_dir, exist_ok=True)
    
    # 6. Execute all 12 queries
    print("Executing SQL queries and saving results as CSV...")
    for q_file in sorted(os.listdir(queries_dir)):
        if not q_file.endswith(".sql"):
            continue
        
        q_path = os.path.join(queries_dir, q_file)
        with open(q_path, "r", encoding="utf-8") as f:
            query_str = f.read()
        
        print(f"Running query: {q_file}")
        
        # Presto/Trino/Athena uses: RANGE BETWEEN INTERVAL '24' HOUR PRECEDING AND CURRENT ROW
        # Spark SQL uses: RANGE BETWEEN INTERVAL 24 HOURS PRECEDING AND CURRENT ROW
        exec_query = query_str
        if "INTERVAL '24' HOUR PRECEDING" in exec_query:
            exec_query = exec_query.replace("INTERVAL '24' HOUR PRECEDING", "INTERVAL 24 HOURS PRECEDING")
        if "INTERVAL '5' MINUTE PRECEDING" in exec_query:
            exec_query = exec_query.replace("INTERVAL '5' MINUTE PRECEDING", "INTERVAL 5 MINUTES PRECEDING")
        
        try:
            res_df = spark.sql(exec_query)
            
            # Save results to CSV
            csv_file_name = q_file.replace(".sql", ".csv")
            csv_path = os.path.join(results_dir, csv_file_name)
            
            # Write using standard python csv writer to avoid spark directory output format
            rows = [list(res_df.columns)]
            for row in res_df.collect():
                rows.append([row[col] for col in res_df.columns])
                
            with open(csv_path, "w", newline="", encoding="utf-8") as csv_f:
                writer = csv.writer(csv_f)
                writer.writerows(rows)
            
            print(f"Successfully saved {csv_file_name} with {len(rows)-1} rows.")
        except Exception as e:
            print(f"Error running query {q_file}: {e}")

if __name__ == "__main__":
    main()
