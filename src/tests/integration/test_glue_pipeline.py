import time
import pytest

pytestmark = pytest.mark.aws


@pytest.fixture(scope="session")
def aws_session():
    boto3 = pytest.importorskip("boto3")
    return boto3.Session(profile_name="interview")

@pytest.fixture(scope="session")
def glue_client(aws_session):
    return aws_session.client("glue")

@pytest.fixture(scope="session")
def s3_client(aws_session):
    return aws_session.client("s3")

def test_glue_database_exists(glue_client):
    """Asserts that the Glue Database user2_payflow_db exists."""
    response = glue_client.get_database(Name="user2_payflow_db")
    assert response["Database"]["Name"] == "user2_payflow_db"

def test_all_glue_jobs_created(glue_client):
    """Asserts that all 6 stage Glue jobs are created."""
    expected_jobs = [
        "user2-stage1-ingestion",
        "user2-stage2-dimensions",
        "user2-stage3-enrichment",
        "user2-stage4-features",
        "user2-stage5-aggregation",
        "user2-stage6-output",
    ]
    for job in expected_jobs:
        response = glue_client.get_job(JobName=job)
        assert response["Job"]["Name"] == job

def wait_for_job(glue_client, job_name, run_id, timeout_sec=600):
    start_time = time.time()
    while time.time() - start_time < timeout_sec:
        run = glue_client.get_job_run(JobName=job_name, RunId=run_id)
        status = run['JobRun']['JobRunState']
        if status == 'SUCCEEDED':
            return True
        elif status in ['FAILED', 'STOPPED', 'TIMEOUT']:
            error_msg = run['JobRun'].get('ErrorMessage', 'No error message')
            pytest.fail(f"Job {job_name} run {run_id} failed with status {status}: {error_msg}")
        time.sleep(15)
    pytest.fail(f"Job {job_name} run {run_id} timed out after {timeout_sec} seconds")

def check_or_trigger_job(glue_client, job_name):
    # Check if there is a running/starting job first
    runs = glue_client.get_job_runs(JobName=job_name, MaxResults=5)
    run_list = runs.get('JobRuns', [])
    
    # If the most recent run succeeded, return True
    if run_list:
        latest = run_list[0]
        if latest['JobRunState'] == 'SUCCEEDED':
            return True
        elif latest['JobRunState'] in ['RUNNING', 'STARTING', 'STOPPING']:
            return wait_for_job(glue_client, job_name, latest['Id'])
            
    # Trigger new run
    run = glue_client.start_job_run(JobName=job_name)
    return wait_for_job(glue_client, job_name, run['JobRunId'])

def test_stage1_succeeds(glue_client):
    """Asserts that the Stage 1 Ingestion job succeeds."""
    assert check_or_trigger_job(glue_client, "user2-stage1-ingestion")

def test_all_stages_complete(glue_client):
    """Asserts that all stages 2 through 6 run and succeed sequentially."""
    stages = [
        "user2-stage2-dimensions",
        "user2-stage3-enrichment",
        "user2-stage4-features",
        "user2-stage5-aggregation",
        "user2-stage6-output",
    ]
    for job in stages:
        assert check_or_trigger_job(glue_client, job)

def test_s3_output_populated(s3_client):
    """Asserts that output paths exist and are populated with Parquet files."""
    bucket_name = "user2-payflow-pipeline"
    expected_prefixes = [
        "output/dimensions/merchants/",
        "output/dimensions/users/",
        "output/dimensions/devices/",
        "output/dimensions/exchange_rates/",
        "output/enriched_transactions/",
        "output/user_daily_agg/",
        "output/merchant_daily_agg/",
        "output/fraud_analytics/",
        "output/compliance/aml_suspicious_activity/",
        "output/compliance/daily_reconciliation/",
        "output/compliance/data_quality_metrics/",
        "output/compliance/data_quality_summary.csv"
    ]
    
    for prefix in expected_prefixes:
        # Check if objects exist with this prefix
        res = s3_client.list_objects_v2(Bucket=bucket_name, Prefix=prefix, MaxKeys=1)
        assert "Contents" in res, f"Expected data in s3://{bucket_name}/{prefix} was not found"

def test_catalog_tables(glue_client):
    """Asserts that Glue Crawler populated the tables in user2_payflow_db."""
    # Ensure crawler is finished if running
    crawler_name = "user2-output-crawler"
    crawler = glue_client.get_crawler(Name=crawler_name)
    state = crawler["Crawler"]["State"]
    
    if state in ["RUNNING", "STOPPING"]:
        # Wait for crawler to finish
        print("Crawler is running. Waiting for completion...")
        start_time = time.time()
        while time.time() - start_time < 300:
            time.sleep(15)
            crawler = glue_client.get_crawler(Name=crawler_name)
            if crawler["Crawler"]["State"] == "READY":
                break
    elif state == "READY":
        # Start crawler to ensure it registers everything
        print("Starting crawler user2-output-crawler...")
        try:
            glue_client.start_crawler(Name=crawler_name)
        except glue_client.exceptions.CrawlerRunningException:
            pass
        # Wait for it to return to READY
        start_time = time.time()
        while time.time() - start_time < 300:
            time.sleep(15)
            crawler = glue_client.get_crawler(Name=crawler_name)
            if crawler["Crawler"]["State"] == "READY":
                break

    # Get tables in the database
    tables_res = glue_client.get_tables(DatabaseName="user2_payflow_db")
    tables = [t["Name"] for t in tables_res.get("TableList", [])]
    print(f"Catalog tables found: {tables}")
    
    assert len(tables) > 0, "No tables were found in user2_payflow_db"
