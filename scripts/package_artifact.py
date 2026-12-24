"""Package src/ and config/ into a portable artifact bundle for GCS deployment.

Produces:
  - <output-dir>/src.zip         (PySpark source + YAML/Python configs, no tests/cache)
  - <output-dir>/manifest.json   (build metadata & target GCS paths)

No cloud credentials are required to run this script.
"""

import argparse
import json
import os
import subprocess
import sys
import zipfile
from datetime import datetime, timezone

EXCLUDE_DIRS = {"__pycache__", ".pytest_cache", "tests"}


def _git_sha(project_root: str) -> str:
    try:
        res = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"],
            cwd=project_root,
            capture_output=True,
            text=True,
            timeout=5,
        )
        if res.returncode == 0:
            return res.stdout.strip()
    except (OSError, subprocess.SubprocessError):
        pass
    return os.environ.get("BUDDY_EXECUTION_REVISION", "unknown")[:12]


def _should_skip_dir(rel_parts: tuple[str, ...]) -> bool:
    return any(part in EXCLUDE_DIRS for part in rel_parts)


def create_artifact_zip(project_root: str, zip_path: str) -> int:
    """Packages src/ and config/ into zip_path and returns file count."""
    file_count = 0
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zipf:
        for top_dir in ("src", "config"):
            abs_dir = os.path.join(project_root, top_dir)
            if not os.path.isdir(abs_dir):
                continue
            for root, dirs, files in os.walk(abs_dir):
                rel_root = os.path.relpath(root, project_root)
                rel_parts = tuple(rel_root.split(os.sep))
                dirs[:] = [d for d in sorted(dirs) if d not in EXCLUDE_DIRS]
                if _should_skip_dir(rel_parts):
                    continue
                for filename in sorted(files):
                    if filename.endswith((".pyc", ".pyo")):
                        continue
                    file_path = os.path.join(root, filename)
                    arcname = os.path.relpath(file_path, project_root).replace(os.sep, "/")
                    zipf.write(file_path, arcname)
                    file_count += 1
    return file_count


def package(project_root: str, output_dir: str) -> dict:
    """Builds src.zip and manifest.json inside output_dir and returns the manifest."""
    os.makedirs(output_dir, exist_ok=True)
    zip_path = os.path.join(output_dir, "src.zip")
    file_count = create_artifact_zip(project_root, zip_path)

    bucket = os.environ.get("GCS_BUCKET", "payflow-pipeline-gcs")
    prefix = os.environ.get("GCS_ARTIFACTS_PREFIX", "payflow/artifacts").strip("/")
    manifest = {
        "artifact": "src.zip",
        "file_count": file_count,
        "size_bytes": os.path.getsize(zip_path),
        "git_sha": _git_sha(project_root),
        "built_at_utc": datetime.now(timezone.utc).isoformat(),
        "target_gcs_uri": f"gs://{bucket}/{prefix}/src.zip",
    }

    manifest_path = os.path.join(output_dir, "manifest.json")
    with open(manifest_path, "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2)
        f.write("\n")

    return manifest


def main() -> int:
    parser = argparse.ArgumentParser(description="Package PayFlow PySpark artifact for GCS.")
    parser.add_argument(
        "--output-dir",
        default="dist",
        help="Directory where src.zip and manifest.json will be written (default: dist).",
    )
    args = parser.parse_args()

    project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
    output_dir = os.path.abspath(os.path.join(project_root, args.output_dir))
    manifest = package(project_root, output_dir)

    print(f"Created {os.path.join(output_dir, manifest['artifact'])}")
    print(f"  Files: {manifest['file_count']}, Size: {manifest['size_bytes']} bytes")
    print(f"  Commit: {manifest['git_sha']}")
    print(f"  Target: {manifest['target_gcs_uri']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
