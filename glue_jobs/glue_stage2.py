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
from src.jobs.stage2_dimensions import run_stage_2

config = get_config("production")
staged_path = config["paths"]["staged"]
output_path = config["paths"]["output"]

run_stage_2(spark, input_path=staged_path, output_path=output_path, config=config)

job.commit()
