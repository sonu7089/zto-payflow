"""Unit tests for GCS configuration helpers and artifact packaging."""

import json
import os
import zipfile

import pytest

from config.gcp_config import gcs_uri, get_gcs_bucket
from scripts.package_artifact import package
from src.lib.utils import get_paths


def test_get_paths_gcs_defaults(monkeypatch):
    """get_paths('gcs') returns gs:// URIs for all pipeline directories."""
    monkeypatch.delenv("GCS_BUCKET", raising=False)
    paths = get_paths("gcs")

    for key in ("raw", "staged", "output", "quarantine", "artifacts", "reports"):
        assert key in paths, f"Missing '{key}' in gcs paths"
        assert paths[key].startswith("gs://"), f"Expected gs:// URI for '{key}': {paths[key]}"


def test_get_paths_gcs_bucket_override(monkeypatch):
    """GCS_BUCKET env var overrides the bucket in get_paths('gcs') and gcp_config."""
    monkeypatch.setenv("GCS_BUCKET", "my-buddy-demo-bucket")

    assert get_gcs_bucket() == "my-buddy-demo-bucket"
    assert gcs_uri("payflow", "artifacts", "src.zip") == (
        "gs://my-buddy-demo-bucket/payflow/artifacts/src.zip"
    )

    paths = get_paths("gcs")
    for key, val in paths.items():
        assert val.startswith("gs://my-buddy-demo-bucket/"), (
            f"Expected overridden bucket for '{key}': {val}"
        )


def test_get_paths_invalid_mode():
    """Unsupported mode raises ValueError."""
    with pytest.raises(ValueError, match="Unknown mode"):
        get_paths("azure")


def test_package_artifact_creates_zip_and_manifest(tmp_path, monkeypatch):
    """package_artifact builds dist/src.zip (without tests/cache) and manifest.json."""
    monkeypatch.setenv("GCS_BUCKET", "test-payflow-bucket")
    monkeypatch.setenv("GCS_ARTIFACTS_PREFIX", "payflow/artifacts")

    project_root = os.path.abspath(
        os.path.join(os.path.dirname(__file__), "..", "..", "..")
    )
    out_dir = tmp_path / "dist"
    manifest = package(project_root, str(out_dir))

    zip_path = out_dir / "src.zip"
    manifest_path = out_dir / "manifest.json"
    assert zip_path.is_file()
    assert manifest_path.is_file()

    with zipfile.ZipFile(zip_path, "r") as zf:
        names = set(zf.namelist())
    assert "config/environments/gcp.yaml" in names
    assert "config/feature_config.yaml" in names
    assert "src/lib/utils.py" in names
    assert not any(n.startswith("src/tests/") for n in names)
    assert not any("__pycache__" in n for n in names)

    with open(manifest_path, "r", encoding="utf-8") as f:
        saved = json.load(f)
    assert saved["artifact"] == "src.zip"
    assert saved["file_count"] == manifest["file_count"]
    assert saved["size_bytes"] > 0
    assert saved["target_gcs_uri"] == "gs://test-payflow-bucket/payflow/artifacts/src.zip"
