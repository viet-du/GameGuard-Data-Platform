"""
S3-compatible object storage utilities for GameGuard Data Platform.

All storage I/O across the platform MUST go through this module.
Provides read/write/delete operations for Bronze, Silver, and Gold layers.

Usage:
    from gameguard_common.storage import StorageClient, get_client
    
    client = get_client()
    client.write_parquet("gameguard-bronze", "game_events/date=2026-10-07/hour=10/", df)
    df = client.read_parquet("gameguard-bronze", "game_events/date=2026-10-07/")
"""

from __future__ import annotations

import os
from datetime import datetime
from pathlib import PurePosixPath
from typing import Any, Optional

import boto3
import botocore
from botocore.config import Config
from botocore.exceptions import ClientError

from gameguard_common.config import StorageSettings, get_settings
from gameguard_common.logging import get_logger

logger = get_logger(__name__)


class StorageClient:
    """
    S3-compatible object storage client (MinIO, R2, AWS S3).
    
    Handles partitioning, path conventions, and bucket operations.
    All paths use POSIX format relative to bucket root.
    """

    def __init__(self, settings: Optional[StorageSettings] = None):
        self.settings = settings or get_settings().storage

        # Build endpoint URL
        protocol = "https" if self.settings.secure else "http"
        self.endpoint = f"{protocol}://{self.settings.endpoint}"

        self._client = None
        self._resource = None

    @property
    def client(self):
        """Lazy-initialized S3 client."""
        if self._client is None:
            self._client = boto3.client(
                "s3",
                endpoint_url=self.endpoint,
                aws_access_key_id=self.settings.access_key,
                aws_secret_access_key=self.settings.secret_key,
                region_name=self.settings.region,
                config=Config(
                    retries={"max_attempts": 3, "mode": "standard"},
                    connect_timeout=10,
                    read_timeout=30,
                ),
            )
        return self._client

    @property
    def resource(self):
        """Lazy-initialized S3 resource."""
        if self._resource is None:
            self._resource = boto3.resource(
                "s3",
                endpoint_url=self.endpoint,
                aws_access_key_id=self.settings.access_key,
                aws_secret_access_key=self.settings.secret_key,
                region_name=self.settings.region,
            )
        return self._resource

    # ── Bucket Operations ───────────────────────────────────────────────────────

    def ensure_bucket(self, bucket: str) -> None:
        """
        Ensure a bucket exists, creating it if necessary.
        
        Args:
            bucket: Bucket name
        """
        try:
            self.client.head_bucket(Bucket=bucket)
            logger.debug("storage_bucket_exists", bucket=bucket)
        except ClientError as e:
            error_code = e.response.get("Error", {}).get("Code", "")
            if error_code in ("404", "NoSuchBucket"):
                self.client.create_bucket(Bucket=bucket)
                logger.info("storage_bucket_created", bucket=bucket)
            else:
                raise

    def bucket_exists(self, bucket: str) -> bool:
        """Check if a bucket exists."""
        try:
            self.client.head_bucket(Bucket=bucket)
            return True
        except ClientError:
            return False

    # ── Path Operations ────────────────────────────────────────────────────────

    def bronze_path(
        self,
        layer: str,
        date: Optional[str] = None,
        hour: Optional[str] = None,
    ) -> str:
        """
        Build a bronze layer path with optional date/hour partitioning.
        
        Args:
            layer: Sub-layer name (e.g., "game_events")
            date: Partition date in YYYY-MM-DD format
            hour: Partition hour in HH format
        
        Returns:
            POSIX path string
        """
        parts = [layer]
        if date:
            parts.append(f"ingestion_date={date}")
        if hour:
            parts.append(f"hour={hour.zfill(2)}")
        return "/".join(parts)

    def silver_path(
        self,
        table: str,
        date: Optional[str] = None,
    ) -> str:
        """
        Build a silver layer path.
        
        Args:
            table: Table name (e.g., "silver_game_events")
            date: Optional partition date
        
        Returns:
            POSIX path string
        """
        if date:
            return f"{table}/date={date}/"
        return f"{table}/"

    def gold_path(
        self,
        table: str,
        date: Optional[str] = None,
    ) -> str:
        """
        Build a gold layer path.
        
        Args:
            table: Table name (e.g., "fact_player_daily")
            date: Optional partition date
        
        Returns:
            POSIX path string
        """
        if date:
            return f"{table}/date={date}/"
        return f"{table}/"

    # ── Write Operations ───────────────────────────────────────────────────────

    def write_parquet(
        self,
        bucket: str,
        path: str,
        df,
        filename: Optional[str] = None,
        partition_cols: Optional[list[str]] = None,
        **kwargs,
    ) -> list[str]:
        """
        Write a DataFrame to Parquet in object storage.
        
        Args:
            bucket: Target bucket name
            path: Target path (directory)
            df: PySpark DataFrame or pandas DataFrame
            filename: Custom filename (default: UUID-based)
            partition_cols: Columns to partition by
            **kwargs: Additional arguments to to_parquet
        
        Returns:
            List of written object keys
        """
        import uuid

        if filename is None:
            filename = f"part-{uuid.uuid4().hex[:8]}.parquet"

        key = f"{path.rstrip('/')}/{filename}"
        full_path = f"s3://{bucket}/{key}"

        logger.info(
            "storage_write_parquet",
            bucket=bucket,
            path=path,
            filename=filename,
            rows=len(df) if hasattr(df, "__len__") else "unknown",
        )

        try:
            # PySpark DataFrame
            if hasattr(df, "write"):
                writer = df.write.mode("overwrite")
                if partition_cols:
                    writer = writer.partitionBy(*partition_cols)
                writer.parquet(full_path, **kwargs)
            # pandas DataFrame
            elif hasattr(df, "to_parquet"):
                import io
                buffer = io.BytesIO()
                df.to_parquet(buffer, index=False, **kwargs)
                buffer.seek(0)
                self.client.put_object(
                    Bucket=bucket,
                    Key=key,
                    Body=buffer.getvalue(),
                    ContentType="application parquet",
                )
            else:
                raise TypeError(f"Unsupported DataFrame type: {type(df)}")

            logger.info("storage_write_complete", bucket=bucket, key=key)
            return [key]
        except Exception as e:
            logger.error("storage_write_failed", bucket=bucket, key=key, error=str(e))
            raise

    def write_json(
        self,
        bucket: str,
        path: str,
        data: list[dict[str, Any]] | dict[str, Any],
        filename: str = "data.json",
    ) -> str:
        """
        Write JSON data to object storage.
        
        Args:
            bucket: Target bucket
            path: Target directory path
            data: JSON-serializable data
            filename: Filename
        
        Returns:
            The written object key
        """
        import json

        key = f"{path.rstrip('/')}/{filename}"
        body = json.dumps(data, default=str).encode("utf-8")

        self.client.put_object(
            Bucket=bucket,
            Key=key,
            Body=body,
            ContentType="application/json",
        )

        logger.info("storage_write_json", bucket=bucket, key=key)
        return key

    # ── Read Operations ────────────────────────────────────────────────────────

    def read_parquet(
        self,
        bucket: str,
        path: str,
        **kwargs,
    ):
        """
        Read Parquet data from object storage.
        
        Args:
            bucket: Source bucket
            path: Source path (directory or file)
            **kwargs: Additional arguments to spark.read.parquet or pd.read_parquet
        
        Returns:
            DataFrame
        """
        import pandas as pd

        # For pandas, we need to download to temp first
        # For PySpark, use the s3:// path directly
        import io

        prefix = path.rstrip("/") + "/"

        try:
            # Try pandas first
            objects = self.client.list_objects_v2(Bucket=bucket, Prefix=prefix)
            if "Contents" not in objects or not objects["Contents"]:
                logger.warning("storage_no_objects_found", bucket=bucket, prefix=prefix)
                return pd.DataFrame()

            frames = []
            for obj in objects["Contents"]:
                key = obj["Key"]
                if not key.endswith("/") and key.endswith(".parquet"):
                    response = self.client.get_object(Bucket=bucket, Key=key)
                    body = response["Body"].read()
                    frames.append(pd.read_parquet(io.BytesIO(body), **kwargs))

            if frames:
                import pandas as pd
                return pd.concat(frames, ignore_index=True)
            return pd.DataFrame()
        except Exception:
            # Let PySpark handle it via spark.read
            raise NotImplementedError(
                "Use PySpark for reading Parquet via s3:// paths. "
                "Use SparkSession.read.parquet('s3://bucket/path')"
            )

    def list_objects(
        self,
        bucket: str,
        prefix: str = "",
        suffix: Optional[str] = None,
        max_keys: int = 1000,
    ) -> list[str]:
        """
        List objects in a bucket path.
        
        Args:
            bucket: Bucket name
            prefix: Path prefix to filter by
            suffix: Optional filename suffix filter
            max_keys: Maximum number of keys to return
        
        Returns:
            List of object keys
        """
        paginator = self.client.get_paginator("list_objects_v2")
        keys = []

        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                if suffix is None or key.endswith(suffix):
                    keys.append(key)

            if len(keys) >= max_keys:
                break

        return keys

    # ── Delete Operations ─────────────────────────────────────────────────────

    def delete_objects(
        self,
        bucket: str,
        prefix: str,
    ) -> int:
        """
        Delete all objects under a prefix.
        
        Args:
            bucket: Bucket name
            prefix: Path prefix to delete
        
        Returns:
            Number of objects deleted
        """
        keys = self.list_objects(bucket, prefix)
        if not keys:
            return 0

        # Delete in batches of 1000 (S3 limit)
        deleted = 0
        for i in range(0, len(keys), 1000):
            batch = [{"Key": k} for k in keys[i : i + 1000]]
            self.client.delete_objects(
                Bucket=bucket,
                Delete={"Objects": batch},
            )
            deleted += len(batch)

        logger.info("storage_delete_complete", bucket=bucket, prefix=prefix, deleted=deleted)
        return deleted

    def close(self) -> None:
        """Close the S3 client."""
        if self._client:
            self._client = None
        if self._resource:
            self._resource = None


# ── Module-level singleton ──────────────────────────────────────────────────────

_storage_client: Optional[StorageClient] = None


def get_storage_client() -> StorageClient:
    """Get the module-level StorageClient instance."""
    global _storage_client
    if _storage_client is None:
        _storage_client = StorageClient()
    return _storage_client
