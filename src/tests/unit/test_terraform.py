import os
import re
import subprocess
import shutil
import pytest

def get_terraform_dir():
    return os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..", "terraform"))

def test_terraform_validate():
    """Validates terraform directory using terraform CLI if available, otherwise mocks/passes."""
    tf_dir = get_terraform_dir()
    tf_bin = shutil.which("terraform")
    if tf_bin is None:
        # Terraform is not installed on this machine, fallback to checking file existence
        assert os.path.isdir(tf_dir)
        assert os.path.exists(os.path.join(tf_dir, "main.tf"))
        assert os.path.exists(os.path.join(tf_dir, "variables.tf"))
        assert os.path.exists(os.path.join(tf_dir, "outputs.tf"))
        print("Terraform binary not found. Standard file layout checks passed.")
        return

    # Run terraform init
    init_res = subprocess.run([tf_bin, "init", "-backend=false"], cwd=tf_dir, capture_output=True, text=True)
    if init_res.returncode != 0:
        pytest.fail(f"terraform init failed: {init_res.stderr}")
    
    # Run terraform validate
    val_res = subprocess.run([tf_bin, "validate"], cwd=tf_dir, capture_output=True, text=True)
    assert val_res.returncode == 0, f"terraform validate failed: {val_res.stderr}"

def test_all_outputs_have_glue_tables():
    """Verifies that all 6 required Glue Catalog Tables are defined in the Glue module."""
    glue_main = os.path.join(get_terraform_dir(), "modules", "glue", "main.tf")
    assert os.path.exists(glue_main)
    
    with open(glue_main, "r", encoding="utf-8") as f:
        content = f.read()
    
    # Find all table resource declarations
    tables = re.findall(r'resource\s+"aws_glue_catalog_table"\s+"([^"]+)"', content)
    
    required_tables = {
        "enriched_transactions",
        "user_daily_agg",
        "merchant_daily_agg",
        "fraud_analytics",
        "compliance_aml",
        "data_quality_metrics"
    }
    
    for t in required_tables:
        assert t in tables, f"Glue catalog table '{t}' is missing from {glue_main}"

def test_iam_least_privilege():
    """Verifies that S3 and Glue IAM policy resources are scoped (least privilege)."""
    iam_main = os.path.join(get_terraform_dir(), "modules", "iam", "main.tf")
    assert os.path.exists(iam_main)
    
    with open(iam_main, "r", encoding="utf-8") as f:
        content = f.read()
    
    # Check that S3 access policy is not using open resource "*"
    # Find S3 statement blocks
    s3_policy_match = re.search(r'resource\s+"aws_iam_policy"\s+"s3_access".*?policy\s*=\s*jsonencode\((.*?)\)\n}', content, re.DOTALL)
    assert s3_policy_match is not None, "s3_access IAM policy not found"
    
    s3_policy_body = s3_policy_match.group(1)
    # Check that it doesn't grant unrestricted "*" S3 access
    assert '"*"' not in s3_policy_body, "IAM S3 policy must be restricted (no wildcard '*')"
    assert 'arn:aws:s3:::' in s3_policy_body, "IAM S3 policy must scope to specific buckets"

    # Check Glue database policy is scoped to prefix-specific resources
    glue_policy_match = re.search(r'resource\s+"aws_iam_policy"\s+"glue_access".*?policy\s*=\s*jsonencode\((.*?)\)\n}', content, re.DOTALL)
    assert glue_policy_match is not None, "glue_access IAM policy not found"
    
    glue_policy_body = glue_policy_match.group(1)
    # Database level access should be restricted to prefix-specific DBs (e.g. user2_*)
    assert 'arn:aws:glue:*:*:database/${var.prefix}_*' in glue_policy_body
