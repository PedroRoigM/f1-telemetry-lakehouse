"""Runtime configuration for local Docker (Redpanda + MinIO) and cloud environments."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True, slots=True)
class LakehouseConfig:
    kafka_bootstrap: str
    topic_valid: str
    topic_dlq: str
    s3_endpoint: str
    s3_access_key: str
    s3_secret_key: str
    s3_region: str
    warehouse_bucket: str
    contract_path: Path
    dbt_project_dir: Path

    @classmethod
    def from_env(cls, root_dir: Path | None = None) -> LakehouseConfig:
        base = root_dir or Path(__file__).resolve().parents[2]
        return cls(
            kafka_bootstrap=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"),
            topic_valid=os.getenv("KAFKA_TOPIC_VALID", "f1.telemetry.raw"),
            topic_dlq=os.getenv("KAFKA_TOPIC_DLQ", "f1.telemetry.dlq"),
            s3_endpoint=os.getenv("S3_ENDPOINT", "http://localhost:9000"),
            s3_access_key=os.getenv("MINIO_ROOT_USER", "lakehouse"),
            s3_secret_key=os.getenv("MINIO_ROOT_PASSWORD", "lakehouse123"),
            s3_region=os.getenv("AWS_REGION", "us-east-1"),
            warehouse_bucket=os.getenv("WAREHOUSE_BUCKET", "f1-lakehouse-warehouse"),
            contract_path=base / "contracts" / "f1_telemetry.yaml",
            dbt_project_dir=base / "dbt_project",
        )
