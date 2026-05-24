import os
import boto3
from pathlib import Path

def setup_s3():
    session = boto3.Session(profile_name="interview")
    s3_client = session.client("s3")
    bucket_name = "user2-payflow-pipeline"
    region = "us-west-2"
    
    # 1. Create S3 Bucket if it doesn't exist
    try:
        s3_client.head_bucket(Bucket=bucket_name)
        print(f"Bucket {bucket_name} already exists.")
    except Exception:
        print(f"Creating bucket {bucket_name}...")
        try:
            s3_client.create_bucket(
                Bucket=bucket_name,
                CreateBucketConfiguration={"LocationConstraint": region}
            )
            print(f"Successfully created bucket {bucket_name}.")
        except Exception as e:
            print(f"Failed to create bucket: {e}")
            raise

    # Helper function to upload directories
    def upload_dir(local_path, s3_prefix):
        local_path = Path(local_path)
        for path in local_path.rglob("*"):
            if path.is_file():
                relative_path = path.relative_to(local_path)
                s3_key = f"{s3_prefix}{relative_path.as_posix()}"
                print(f"Uploading {path} to s3://{bucket_name}/{s3_key}")
                s3_client.upload_file(str(path), bucket_name, s3_key)

    # 2. Upload sample_data to raw/
    print("Uploading sample_data to raw/...")
    upload_dir("./sample_data", "raw/")
    
    # 3. Upload src to scripts/src/
    print("Uploading src to scripts/src/...")
    upload_dir("./src", "scripts/src/")

    # 4. Create empty folder placeholders (.keep files) for the zones
    zones = ["staged/", "output/", "quarantine/", "temp/"]
    for zone in zones:
        key = f"{zone}.keep"
        print(f"Creating placeholder s3://{bucket_name}/{key}")
        s3_client.put_object(Bucket=bucket_name, Key=key, Body=b"")

    print("S3 setup and data upload completed successfully!")

if __name__ == "__main__":
    setup_s3()
