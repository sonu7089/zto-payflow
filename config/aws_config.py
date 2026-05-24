"""AWS resource configuration and naming helper functions.

All AWS resources must be prefixed with 'user2-' (or 'user2_' for Glue databases).
"""

RESOURCE_PREFIX = "user2"

# S3 Buckets and Paths
S3_BUCKET = f"{RESOURCE_PREFIX}-payflow-pipeline"
S3_RAW_PATH = f"s3://{S3_BUCKET}/raw"
S3_STAGED_PATH = f"s3://{S3_BUCKET}/staged"
S3_OUTPUT_PATH = f"s3://{S3_BUCKET}/output"

# Glue Database
GLUE_DATABASE = f"{RESOURCE_PREFIX}_payflow_pipeline"

# Helper Functions
def resource_name(name: str) -> str:
    """Appends the standard resource prefix with a hyphen.
    
    Args:
        name: Name of the resource.
        
    Returns:
        str: Prefixed resource name.
    """
    return f"{RESOURCE_PREFIX}-{name}"

def glue_db_name(name: str) -> str:
    """Appends the standard resource prefix with an underscore (valid for Glue databases).
    
    Args:
        name: Name of the database.
        
    Returns:
        str: Prefixed Glue database name.
    """
    return f"{RESOURCE_PREFIX}_{name}"

# Glue Job Names mapping stage numbers to job names
GLUE_JOBS = {
    1: resource_name("stage1-ingestion"),
    2: resource_name("stage2-scd-currency"),
    3: resource_name("stage3-enrichment"),
    4: resource_name("stage4-features"),
    5: resource_name("stage5-aggregates"),
    6: resource_name("stage6-compliance-dq")
}
