"""Runtime settings read from environment variables (never hardcode credentials)."""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class MinioSettings:
    endpoint: str
    access_key: str
    secret_key: str
    bucket: str

    @classmethod
    def from_env(cls) -> MinioSettings:
        return cls(
            # localhost:9000 from your laptop; containers override with minio:9000
            endpoint=os.environ.get("MINIO_ENDPOINT", "localhost:9000"),
            access_key=os.environ["MINIO_ROOT_USER"],
            secret_key=os.environ["MINIO_ROOT_PASSWORD"],
            bucket=os.environ.get("MINIO_BUCKET", "raw"),
        )

    @property
    def base_uri(self) -> str:
        return f"s3://{self.bucket}"

    def delta_storage_options(self) -> dict[str, str]:
        """object_store settings for delta-rs talking to MinIO."""
        return {
            "AWS_ENDPOINT_URL": f"http://{self.endpoint}",
            "AWS_ACCESS_KEY_ID": self.access_key,
            "AWS_SECRET_ACCESS_KEY": self.secret_key,
            "AWS_REGION": "us-east-1",  # MinIO ignores it, but the S3 client wants one
            "AWS_ALLOW_HTTP": "true",
            # No locking option needed for concurrent commits (backfills write up to 4
            # days of a DAG at once): delta-rs creates each log entry with a conditional
            # PUT (If-None-Match), which MinIO supports, so a commit can't overwrite another
        }


@dataclass(frozen=True)
class WarehouseSettings:
    host: str
    port: int
    dbname: str
    user: str
    password: str

    @classmethod
    def from_env(cls) -> WarehouseSettings:
        return cls(
            # localhost from your laptop; containers override with postgres
            host=os.environ.get("POSTGRES_HOST", "localhost"),
            port=int(os.environ.get("POSTGRES_PORT", "5432")),
            dbname=os.environ["WAREHOUSE_DB"],
            user=os.environ["LOADER_USER"],
            password=os.environ["LOADER_PASSWORD"],
        )
