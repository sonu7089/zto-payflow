"""GCP / GCS resource configuration loaded from environment variables.

Values default to safe placeholders so no project IDs, buckets, or credentials
are hardcoded in source control. Override them via Buddy CI/CD environment
variables or your local shell.
"""

import os

GCP_PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "your-gcp-project-id")
GCP_REGION = os.environ.get("GCP_REGION", "us-central1")
GCS_BUCKET = os.environ.get("GCS_BUCKET", "payflow-pipeline-gcs")

GCS_ARTIFACTS_PREFIX = os.environ.get("GCS_ARTIFACTS_PREFIX", "payflow/artifacts")
GCS_REPORTS_PREFIX = os.environ.get("GCS_REPORTS_PREFIX", "payflow/reports")


def get_gcs_bucket() -> str:
    """Returns the active GCS bucket name (reading env var dynamically)."""
    return os.environ.get("GCS_BUCKET", "payflow-pipeline-gcs")


def gcs_uri(*parts: str) -> str:
    """Builds a gs:// URI inside the configured bucket."""
    bucket = get_gcs_bucket()
    cleaned = [p.strip("/") for p in parts if p and p.strip("/")]
    if not cleaned:
        return f"gs://{bucket}"
    return f"gs://{bucket}/{'/'.join(cleaned)}"
