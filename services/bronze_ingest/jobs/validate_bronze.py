"""
Bronze data validation.

Validates that bronze-layer data exists and is structurally sound for the
given partition date.  Runs as an Airflow task (``BashOperator`` /
``PythonOperator``) so it must avoid heavyweight dependencies like Spark.

Checks performed
----------------
1. ``s3a://{bucket_bronze}/game_events/ingestion_date={date}/`` exists and
   contains at least one parquet object (data presence).
2. At least one Quarantine path; warn (but do not fail) if missing.
3. Parquet files have a non-zero size on disk (no empty placeholders).
4. JSON checkpoint file with the per-date validation summary.

This script can also be invoked standalone:

    python validate_bronze.py --date 2026-10-07 \\
        --checkpoint /tmp/bronze_validation.json

Exit code is ``0`` on success, ``1`` on any hard failure.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from typing import Any


def _get_endpoint() -> str:
    # Airflow runtime — env vars come from docker-compose / .env on host.
    return os.getenv("AWS_ENDPOINT_URL") or os.getenv("MINIO_ENDPOINT") or "minio:9000"


def _get_credentials() -> tuple[str, str]:
    return (
        os.getenv("AWS_ACCESS_KEY_ID") or os.getenv("MINIO_ACCESS_KEY") or "minioadmin",
        os.getenv("AWS_SECRET_ACCESS_KEY") or os.getenv("MINIO_SECRET_KEY") or "minioadmin",
    )


def _get_buckets() -> dict[str, str]:
    return {
        "bronze": os.getenv("MINIO_BUCKET_BRONZE", "gameguard-bronze"),
        "silver": os.getenv("MINIO_BUCKET_SILVER", "gameguard-silver"),
        "gold": os.getenv("MINIO_BUCKET_GOLD", "gameguard-gold"),
    }


def _make_s3_client():
    import boto3
    from botocore.client import Config

    endpoint = _get_endpoint()
    if not endpoint.startswith("http://") and not endpoint.startswith("https://"):
        endpoint = f"http://{endpoint}"

    access, secret = _get_credentials()
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access,
        aws_secret_access_key=secret,
        region_name=os.getenv("MINIO_REGION", "us-east-1"),
        config=Config(signature_version="s3v4"),
    )


def validate(date: str, checkpoint: str | None) -> dict[str, Any]:
    """Run DQ checks for ``date`` and return a summary dict.

    Writes ``checkpoint`` JSON if a path is supplied.
    Raises ``SystemExit(1)`` on hard failure.
    """
    s3 = _make_s3_client()
    buckets = _get_buckets()
    prefix = f"game_events/ingestion_date={date}/"

    summary: dict[str, Any] = {
        "date": date,
        "validated_at": datetime.now(timezone.utc).isoformat(),
        "checks": [],
        "passed": True,
        "errors": [],
    }

    # Check 1 — bucket accessible
    try:
        s3.head_bucket(Bucket=buckets["bronze"])
    except Exception as exc:  # noqa: BLE001
        summary["errors"].append(f"bucket_unreachable: {exc!r}")
        summary["passed"] = False
        _finalize(summary, checkpoint)
        return summary

    summary["checks"].append({"name": "bucket_reachable", "passed": True})

    # Check 2 — partition prefix exists with parquet objects
    objects: list[dict[str, Any]] = []
    try:
        paginator = s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=buckets["bronze"], Prefix=prefix):
            objects.extend(page.get("Contents") or [])
    except Exception as exc:  # noqa: BLE001
        summary["errors"].append(f"list_failed: {exc!r}")
        summary["passed"] = False
        _finalize(summary, checkpoint)
        return summary

    parquet_files = [obj for obj in objects if obj.get("Key", "").endswith(".parquet")]
    if not parquet_files:
        summary["errors"].append(f"no_data: no parquet under {prefix}")
        summary["passed"] = False
        _finalize(summary, checkpoint)
        return summary

    total_bytes = sum(obj.get("Size", 0) for obj in parquet_files)
    if total_bytes == 0:
        summary["errors"].append("empty_files: all parquet objects are 0 bytes")
        summary["passed"] = False
        _finalize(summary, checkpoint)
        return summary

    summary["checks"].append({
        "name": "data_present",
        "passed": True,
        "files": len(parquet_files),
        "bytes": total_bytes,
    })

    # Check 3 — optional quarantine path; warn-only
    quarantine_prefix = "quarantine/"
    try:
        q_objects = list(
            s3.list_objects_v2(Bucket=buckets["bronze"], Prefix=quarantine_prefix).get(
                "Contents", []
            )
        )
        summary["checks"].append({
            "name": "quarantine_path",
            "passed": True,
            "warn": len(q_objects) == 0,
            "files": len(q_objects),
        })
    except Exception as exc:  # noqa: BLE001
        summary["checks"].append({
            "name": "quarantine_path",
            "passed": False,
            "warn": True,
            "error": repr(exc),
        })

    _finalize(summary, checkpoint)
    return summary


def _finalize(summary: dict[str, Any], checkpoint: str | None) -> None:
    if checkpoint:
        os.makedirs(os.path.dirname(checkpoint) or ".", exist_ok=True)
        with open(checkpoint, "w", encoding="utf-8") as f:
            json.dump(summary, f, indent=2)

    if summary["passed"]:
        print(json.dumps({"event": "bronze_validation_passed", **summary}))
    else:
        print(json.dumps({"event": "bronze_validation_failed", **summary}))
        sys.exit(1)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", required=True, help="YYYY-MM-DD")
    parser.add_argument(
        "--checkpoint",
        default="/tmp/bronze_validation.json",
        help="Path where the validation JSON should be written",
    )
    args = parser.parse_args()
    validate(args.date, args.checkpoint)


if __name__ == "__main__":
    main()
