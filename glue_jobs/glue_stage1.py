import sys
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
from src.jobs.stage1_ingestion import run_stage_1

config = get_config("production")
raw_path = config["paths"]["raw"]
staged_path = config["paths"]["staged"]

run_stage_1(spark, input_path=raw_path, output_path=staged_path, config=config)

job.commit()
