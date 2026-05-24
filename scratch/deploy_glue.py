import os
import zipfile
import boto3

def create_zip(zip_path, src_dir, config_dir):
    """Creates a zip file containing src/ and config/ directories."""
    print(f"Creating zip archive at {zip_path}...")
    with zipfile.ZipFile(zip_path, 'w', zipfile.ZIP_DEFLATED) as zipf:
        # Add src/ folder contents
        for root, dirs, files in os.walk(src_dir):
            for file in files:
                if '__pycache__' in root or '.pytest_cache' in root:
                    continue
                file_path = os.path.join(root, file)
                # Keep relative path under 'src/'
                arcname = os.path.relpath(file_path, os.path.dirname(src_dir))
                zipf.write(file_path, arcname)
                
        # Add config/ folder contents
        for root, dirs, files in os.walk(config_dir):
            for file in files:
                if '__pycache__' in root:
                    continue
                file_path = os.path.join(root, file)
                # Keep relative path under 'config/'
                arcname = os.path.relpath(file_path, os.path.dirname(config_dir))
                zipf.write(file_path, arcname)
    print("Zip archive created successfully.")

def main():
    project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
    src_dir = os.path.join(project_root, "src")
    config_dir = os.path.join(project_root, "config")
    zip_path = os.path.join(project_root, "src.zip")
    
    # 1. Create zip package
    create_zip(zip_path, src_dir, config_dir)
    
    # 2. Connect to AWS via boto3 using the interview profile
    print("Connecting to AWS Glue and S3 clients...")
    session = boto3.Session(profile_name="interview")
    s3 = session.client("s3")
    glue = session.client("glue")
    
    bucket_name = "user2-payflow-pipeline"
    
    # 3. Create Glue database if not exists
    db_name = "user2_payflow_db"
    try:
        glue.get_database(Name=db_name)
        print(f"Glue database {db_name} already exists.")
    except glue.exceptions.EntityNotFoundException:
        print(f"Glue database {db_name} not found. Creating...")
        glue.create_database(DatabaseInput={'Name': db_name})
        print(f"Glue database {db_name} created successfully.")
        
    # Also create user2_payflow_database for architecture/Least Privilege alignment
    db_name_alt = "user2_payflow_database"
    try:
        glue.get_database(Name=db_name_alt)
        print(f"Glue database {db_name_alt} already exists.")
    except glue.exceptions.EntityNotFoundException:
        print(f"Glue database {db_name_alt} not found. Creating...")
        glue.create_database(DatabaseInput={'Name': db_name_alt})
        print(f"Glue database {db_name_alt} created successfully.")
        
    # 4. Upload zip package to S3
    zip_key = "scripts/src.zip"
    print(f"Uploading {zip_path} to s3://{bucket_name}/{zip_key}...")
    s3.upload_file(zip_path, bucket_name, zip_key)
    print("Uploaded src.zip successfully.")
    
    # 5. Upload Glue wrapper scripts to S3
    glue_jobs_dir = os.path.join(project_root, "glue_jobs")
    for file in os.listdir(glue_jobs_dir):
        if not file.endswith(".py"):
            continue
        local_script_path = os.path.join(glue_jobs_dir, file)
        s3_key = f"scripts/{file}"
        print(f"Uploading {local_script_path} to s3://{bucket_name}/{s3_key}...")
        s3.upload_file(local_script_path, bucket_name, s3_key)
    print("All Glue wrapper scripts uploaded successfully.")
    
    # 6. Define and Create/Update Glue jobs
    job_definitions = [
        {"name": "user2-stage1-ingestion", "script": "glue_stage1.py"},
        {"name": "user2-stage2-dimensions", "script": "glue_stage2.py"},
        {"name": "user2-stage3-enrichment", "script": "glue_stage3.py"},
        {"name": "user2-stage4-features", "script": "glue_stage4.py"},
        {"name": "user2-stage5-aggregation", "script": "glue_stage5.py"},
        {"name": "user2-stage6-output", "script": "glue_stage6.py"},
    ]
    
    role_arn = "arn:aws:iam::058264485695:role/AWSGlueServiceRole"
    
    for job_def in job_definitions:
        job_name = job_def["name"]
        script_uri = f"s3://{bucket_name}/scripts/{job_def['script']}"
        
        job_args = {
            'Name': job_name,
            'Role': role_arn,
            'ExecutionProperty': {
                'MaxConcurrentRuns': 1
            },
            'Command': {
                'Name': 'glueetl',
                'ScriptLocation': script_uri,
                'PythonVersion': '3'
            },
            'DefaultArguments': {
                '--S3_BUCKET': bucket_name,
                '--extra-py-files': f"s3://{bucket_name}/scripts/src.zip",
                '--TempDir': f"s3://{bucket_name}/temp/",
                '--job-bookmark-option': 'job-bookmark-disable'
            },
            'MaxRetries': 0,
            'Timeout': 240,
            'GlueVersion': '4.0',
            'NumberOfWorkers': 2,
            'WorkerType': 'G.1X'
        }
        
        try:
            glue.get_job(JobName=job_name)
            print(f"Job {job_name} already exists. Updating...")
            job_update = dict(job_args)
            del job_update['Name']
            glue.update_job(JobName=job_name, JobUpdate=job_update)
            print(f"Successfully updated job {job_name}")
        except glue.exceptions.EntityNotFoundException:
            print(f"Job {job_name} not found. Creating...")
            glue.create_job(**job_args)
            print(f"Successfully created job {job_name}")
            
    # 7. Create/Update Glue Crawler
    crawler_name = "user2-output-crawler"
    try:
        glue.get_crawler(Name=crawler_name)
        print(f"Crawler {crawler_name} already exists. Updating...")
        glue.update_crawler(
            Name=crawler_name,
            Role=role_arn,
            DatabaseName=db_name,
            Targets={'S3Targets': [{'Path': f"s3://{bucket_name}/output/"}]}
        )
        print(f"Successfully updated crawler {crawler_name}")
    except glue.exceptions.EntityNotFoundException:
        print(f"Crawler {crawler_name} not found. Creating...")
        glue.create_crawler(
            Name=crawler_name,
            Role=role_arn,
            DatabaseName=db_name,
            Targets={'S3Targets': [{'Path': f"s3://{bucket_name}/output/"}]}
        )
        print(f"Successfully created crawler {crawler_name}")
            
    print("\nDeployment Completed Successfully!")

if __name__ == "__main__":
    main()
