import boto3

def list_root_s3():
    session = boto3.Session(profile_name="interview")
    s3 = session.client("s3")
    bucket_name = "interview-shared-bucket-zto"
    
    # List files under 'user2/' but exclude 'user2/project/' prefix for clarity
    response = s3.list_objects_v2(Bucket=bucket_name, Prefix="user2/")
    if "Contents" in response:
        print("Found files in user2/:")
        for obj in response["Contents"]:
            key = obj['Key']
            if not key.startswith("user2/project/"):
                print(f"  {key} ({obj['Size']} bytes)")
    else:
        print("No files found under user2/ prefix.")

if __name__ == "__main__":
    list_root_s3()
