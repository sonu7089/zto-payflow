import sys
import os
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

# Get arguments passed to the job
args = getResolvedOptions(sys.argv, ["JOB_NAME", "S3_BUCKET"])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

# Load configuration and run stage logic
from src.lib.utils import get_config
from src.jobs.stage6_output import run_stage_6

config = get_config("production")
output_path = config["paths"]["output"]
enriched_txn_path = os.path.join(output_path, "enriched_transactions").replace("\\", "/")

run_stage_6(spark, input_path=enriched_txn_path, output_path=output_path, config=config)

job.commit()
