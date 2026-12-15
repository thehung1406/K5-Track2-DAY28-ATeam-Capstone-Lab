"""Environment configuration for the Lakehouse pipeline service."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    pipeline_token: str
    kafka_bootstrap: str
    minio_endpoint: str
    minio_access_key: str
    minio_secret_key: str
    lake_bucket: str
    pg_host: str
    pg_port: str
    pg_db: str
    ingest_user: str
    ingest_password: str
    contract_path: Path
    docs_path: Path
    litellm_url: str
    litellm_api_key: str
    qdrant_url: str
    qdrant_api_key: str
    qdrant_collection: str

    @property
    def ingest_dsn(self) -> str:
        return (
            f"postgresql://{self.ingest_user}:{self.ingest_password}"
            f"@{self.pg_host}:{self.pg_port}/{self.pg_db}"
        )

    @property
    def delta_storage_options(self) -> dict[str, str]:
        return {
            "AWS_ENDPOINT_URL": self.minio_endpoint,
            "AWS_ACCESS_KEY_ID": self.minio_access_key,
            "AWS_SECRET_ACCESS_KEY": self.minio_secret_key,
            "AWS_REGION": "us-east-1",
            "AWS_ALLOW_HTTP": "true",
            "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
            "AWS_EC2_METADATA_DISABLED": "true",
        }


def load_settings() -> Settings:
    return Settings(
        pipeline_token=os.getenv("PIPELINE_TOKEN", ""),
        kafka_bootstrap=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        minio_endpoint=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        minio_access_key=os.getenv("MINIO_ROOT_USER", "minioadmin"),
        minio_secret_key=os.getenv("MINIO_ROOT_PASSWORD", ""),
        lake_bucket=os.getenv("LAKE_BUCKET", "lake"),
        pg_host=os.getenv("PG_HOST", "postgres"),
        pg_port=os.getenv("PG_PORT", "5432"),
        pg_db=os.getenv("PG_DB", "capstone"),
        ingest_user=os.getenv("INGEST_DB_USER", "ingest"),
        ingest_password=os.getenv("INGEST_DB_PASSWORD", ""),
        contract_path=Path(os.getenv("CONTRACT_PATH", "/app/contracts/silver_contract.yaml")),
        docs_path=Path(os.getenv("DOCS_PATH", "/app/data/generated/documents.jsonl")),
        litellm_url=os.getenv("LITELLM_URL", "http://litellm:4000"),
        litellm_api_key=os.getenv("LITELLM_API_KEY", os.getenv("LITELLM_MASTER_KEY", "")),
        qdrant_url=os.getenv("QDRANT_URL", "http://qdrant:6333"),
        qdrant_api_key=os.getenv("QDRANT_API_KEY", ""),
        qdrant_collection=os.getenv("QDRANT_COLLECTION", "docs"),
    )
