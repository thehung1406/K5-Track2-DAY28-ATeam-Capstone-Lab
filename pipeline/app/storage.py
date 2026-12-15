"""MinIO S3 + Delta Lake storage helpers."""

from __future__ import annotations

import json
from typing import Any

import boto3
import pyarrow as pa
from botocore.exceptions import ClientError
from deltalake import DeltaTable, write_deltalake

from app.config import Settings


class LakeStorage:
    """Wrapper around MinIO S3 (JSON objects) and Delta Lake tables."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.bucket = settings.lake_bucket
        self.s3 = boto3.client(
            "s3",
            endpoint_url=settings.minio_endpoint,
            aws_access_key_id=settings.minio_access_key,
            aws_secret_access_key=settings.minio_secret_key,
            region_name="us-east-1",
        )

    def table_uri(self, rel_path: str) -> str:
        rel_path = rel_path.strip("/")
        return f"s3://{self.bucket}/{rel_path}"

    def table_exists(self, rel_path: str) -> bool:
        try:
            return DeltaTable.is_deltatable(
                self.table_uri(rel_path),
                storage_options=self.settings.delta_storage_options,
            )
        except Exception:
            return False

    def read_delta(self, rel_path: str, version: int | None = None) -> pa.Table | None:
        if not self.table_exists(rel_path):
            return None
        dt = DeltaTable(
            self.table_uri(rel_path),
            version=version,
            storage_options=self.settings.delta_storage_options,
        )
        return dt.to_pyarrow_table()

    def write_delta(self, rel_path: str, table: pa.Table, mode: str = "overwrite") -> int:
        uri = self.table_uri(rel_path)
        write_deltalake(
            uri,
            table,
            mode=mode,
            storage_options=self.settings.delta_storage_options,
        )
        dt = DeltaTable(uri, storage_options=self.settings.delta_storage_options)
        return int(dt.version())

    def table_info(self, rel_path: str) -> dict[str, Any] | None:
        if not self.table_exists(rel_path):
            return None
        dt = DeltaTable(
            self.table_uri(rel_path),
            storage_options=self.settings.delta_storage_options,
        )
        return {
            "table": rel_path,
            "version": int(dt.version()),
            "rows": int(dt.to_pyarrow_table().num_rows),
        }

    def put_json(self, key: str, payload: Any) -> None:
        body = json.dumps(payload, ensure_ascii=False, indent=2, default=str).encode("utf-8")
        self.s3.put_object(
            Bucket=self.bucket,
            Key=key.lstrip("/"),
            Body=body,
            ContentType="application/json; charset=utf-8",
        )

    def get_json(self, key: str) -> Any | None:
        try:
            resp = self.s3.get_object(Bucket=self.bucket, Key=key.lstrip("/"))
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code in ("NoSuchKey", "404", "NotFound"):
                return None
            raise
        return json.loads(resp["Body"].read().decode("utf-8"))

    def list_keys(self, prefix: str) -> list[str]:
        paginator = self.s3.get_paginator("list_objects_v2")
        keys: list[str] = []
        for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix.lstrip("/")):
            for item in page.get("Contents", []):
                keys.append(item["Key"])
        return keys
