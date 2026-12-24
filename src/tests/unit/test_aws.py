import os
import pytest
from config.aws_config import S3_BUCKET, resource_name, glue_db_name
from src.lib.utils import get_paths

def test_resource_name_prefix():
    """Validates that resource name prefix and Glue DB prefix are applied correctly."""
    assert resource_name("my-bucket") == "user2-my-bucket"
    assert resource_name("my-job") == "user2-my-job"
    assert glue_db_name("my_db") == "user2_my_db"

@pytest.mark.aws
def test_s3_bucket_exists():
    """Validates S3 bucket exists and is accessible using the interview profile."""
    boto3 = pytest.importorskip("boto3")
    session = boto3.Session(profile_name="interview")
    s3 = session.client("s3")
    try:
        s3.head_bucket(Bucket=S3_BUCKET)
        bucket_exists = True
    except Exception as e:
        bucket_exists = False
        print(f"Error checking bucket: {e}")
    assert bucket_exists, f"S3 bucket '{S3_BUCKET}' does not exist or is not accessible."

@pytest.mark.aws
def test_raw_data_uploaded():
    """Validates all 6 raw source datasets are successfully uploaded to S3."""
    boto3 = pytest.importorskip("boto3")
    session = boto3.Session(profile_name="interview")
    s3 = session.client("s3")
    
    expected_files = [
        "raw/merchants/merchants.csv",
        "raw/users/users.json",
        "raw/device_fingerprints/devices.json",
        "raw/fraud_labels/fraud_labels.csv",
        "raw/exchange_rates/exchange_rates.csv"
    ]
    
    # Check individual flat files
    for file_key in expected_files:
        try:
            s3.head_object(Bucket=S3_BUCKET, Key=file_key)
        except Exception:
            pytest.fail(f"Raw data file '{file_key}' was not found in S3 bucket '{S3_BUCKET}'.")
            
    # Check transactions directory structure (since it contains partitions)
    response = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix="raw/transactions/", MaxKeys=5)
    assert "Contents" in response, f"Transactions not found under 'raw/transactions/' in S3 bucket '{S3_BUCKET}'."
    assert len(response["Contents"]) > 0, f"No partition files found under 'raw/transactions/' in S3 bucket '{S3_BUCKET}'."

def test_get_paths_local():
    """Validates get_paths('local') returns local paths and not S3 paths."""
    paths = get_paths("local")
    assert "raw" in paths
    assert "staged" in paths
    assert "output" in paths
    assert "quarantine" in paths
    
    for key, val in paths.items():
        assert not val.startswith("s3://"), f"Local path for '{key}' should not be an S3 URI: {val}"
        # Ensure they are absolute paths resolved relative to the workspace
        assert os.path.isabs(val), f"Local path for '{key}' should be an absolute path: {val}"

def test_get_paths_glue():
    """Validates get_paths('glue') returns correct S3 URIs."""
    paths = get_paths("glue")
    assert "raw" in paths
    assert "staged" in paths
    assert "output" in paths
    assert "quarantine" in paths
    
    for key, val in paths.items():
        assert val.startswith("s3://"), f"Glue path for '{key}' should be an S3 URI: {val}"
        assert f"s3://{S3_BUCKET}/" in val, f"Glue path for '{key}' should target S3 bucket '{S3_BUCKET}': {val}"
