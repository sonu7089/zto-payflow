import os
from pathlib import Path

def setup_aws_credentials():
    aws_dir = Path.home() / ".aws"
    aws_dir.mkdir(exist_ok=True)
    
    credentials_path = aws_dir / "credentials"
    config_path = aws_dir / "config"
    
    # Credentials contents
    credentials_content = """[interview]
aws_access_key_id = <PLACEHOLDER_AWS_ACCESS_KEY_ID>
aws_secret_access_key = <PLACEHOLDER_AWS_SECRET_ACCESS_KEY>
"""
    
    # Config contents
    config_content = """[profile interview]
region = us-west-2
output = json
"""
    
    # Append or write credentials
    if credentials_path.exists():
        content = credentials_path.read_text()
        if "[interview]" not in content:
            print("Adding interview profile to credentials file...")
            credentials_path.write_text(content + "\n" + credentials_content)
        else:
            print("interview profile already exists in credentials file.")
    else:
        print("Creating credentials file...")
        credentials_path.write_text(credentials_content)
        
    # Append or write config
    if config_path.exists():
        content = config_path.read_text()
        if "[profile interview]" not in content:
            print("Adding interview profile to config file...")
            config_path.write_text(content + "\n" + config_content)
        else:
            print("interview profile already exists in config file.")
    else:
        print("Creating config file...")
        config_path.write_text(config_content)

if __name__ == "__main__":
    setup_aws_credentials()
    
    # Verify STS access
    import boto3
    try:
        session = boto3.Session(profile_name="interview")
        sts = session.client("sts")
        identity = sts.get_caller_identity()
        print("Successfully authenticated as:", identity["Arn"])
    except Exception as e:
        print("Failed to authenticate:", e)
