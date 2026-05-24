import os
import boto3

def upload_project():
    session = boto3.Session(profile_name="interview")
    s3 = session.client("s3")
    bucket_name = "interview-shared-bucket-zto"
    
    exclude_prefixes = [
        ".git",
        "output",
        "__pycache__",
        ".pytest_cache",
        ".venv",
        ".benchmarks",
        ".antigravitycli",
        "src.zip",
        ".coverage",
        ".gemini"
    ]
    
    total_uploaded = 0
    for root, dirs, files in os.walk("."):
        # Filter directories to avoid descending into excluded ones
        dirs[:] = [d for d in dirs if d not in exclude_prefixes and not d.startswith(".")]
        
        for file in files:
            file_path = os.path.join(root, file)
            # Normalize path separators
            norm_path = file_path.replace("\\", "/")
            if norm_path.startswith("./"):
                norm_path = norm_path[2:]
                
            # Extra filter check
            skip = False
            for excl in exclude_prefixes:
                if norm_path.startswith(excl + "/") or norm_path == excl:
                    skip = True
                    break
            if skip:
                continue
                
            s3_key = f"user2/project/{norm_path}"
            print(f"Uploading {file_path} to s3://{bucket_name}/{s3_key}")
            s3.upload_file(file_path, bucket_name, s3_key)
            total_uploaded += 1
            
    print(f"Project upload completed. Total files uploaded: {total_uploaded}")

if __name__ == "__main__":
    upload_project()
