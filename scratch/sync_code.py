import os
import boto3
from pathlib import Path

def sync_code():
    session = boto3.Session(profile_name="interview")
    s3_client = session.client("s3")
    bucket_name = "user2-payflow-pipeline"
    
    def upload_clean_dir(local_path, s3_prefix):
        local_path = Path(local_path)
        for path in local_path.rglob("*"):
            # Exclude pycache, pytest_cache, and other temporary files
            if any(part in path.parts for part in ["__pycache__", ".pytest_cache", ".git"]):
                continue
            if path.is_file():
                relative_path = path.relative_to(local_path)
                s3_key = f"{s3_prefix}{relative_path.as_posix()}"
                print(f"Uploading {path} to s3://{bucket_name}/{s3_key}")
                s3_client.upload_file(str(path), bucket_name, s3_key)

    print("Uploading clean src to scripts/src/...")
    upload_clean_dir("./src", "scripts/src/")

    print("Uploading clean config to scripts/config/...")
    upload_clean_dir("./config", "scripts/config/")

    print("Code sync completed successfully!")

if __name__ == "__main__":
    sync_code()
