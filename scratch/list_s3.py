import boto3

def list_s3():
    session = boto3.Session(profile_name="interview")
    s3 = session.client("s3")
    bucket_name = "interview-shared-bucket-zto"
    
    response = s3.list_objects_v2(Bucket=bucket_name, Prefix="user2/project/", MaxKeys=20)
    if "Contents" in response:
        print("Found files in S3:")
        for obj in response["Contents"]:
            print(f"  {obj['Key']} ({obj['Size']} bytes)")
    else:
        print("No files found under user2/project/ prefix.")

if __name__ == "__main__":
    list_s3()
