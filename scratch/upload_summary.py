import boto3
import os

def upload_summary_documents():
    session = boto3.Session(profile_name="interview")
    s3 = session.client("s3")
    bucket_name = "interview-shared-bucket-zto"
    
    files_to_upload = {
        "docs/submission_summary.pdf": "user2/submission_summary.pdf",
        "docs/submission_summary.docx": "user2/submission_summary.docx"
    }
    
    for local_path, s3_key in files_to_upload.items():
        if os.path.exists(local_path):
            print(f"Uploading {local_path} to s3://{bucket_name}/{s3_key}...")
            s3.upload_file(local_path, bucket_name, s3_key)
            print(f"Successfully uploaded {local_path} to S3.")
        else:
            print(f"Error: Local file {local_path} does not exist.")

if __name__ == "__main__":
    upload_summary_documents()
