"""Kafka/Redpanda consumer -> deduplicated Silver Parquet landing on S3/MinIO via DuckDB."""

from __future__ import annotations

import json
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb

from f1_lakehouse.config import LakehouseConfig


@dataclass(slots=True)
class SilverLoadStats:
    consumed_valid: int
    deduped_silver_rows: int
    dlq_observed: int
    s3_silver_uri: str
    duration_ms: float


def _configure_duckdb_s3(con: duckdb.DuckDBPyConnection, cfg: LakehouseConfig) -> None:
    endpoint_host = cfg.s3_endpoint.replace("http://", "").replace("https://", "")
    use_ssl = "true" if cfg.s3_endpoint.startswith("https://") else "false"
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"SET s3_endpoint='{endpoint_host}';")
    con.execute(f"SET s3_access_key_id='{cfg.s3_access_key}';")
    con.execute(f"SET s3_secret_access_key='{cfg.s3_secret_key}';")
    con.execute(f"SET s3_region='{cfg.s3_region}';")
    con.execute(f"SET s3_use_ssl={use_ssl};")
    con.execute("SET s3_url_style='path';")


def _drain_topic(bootstrap: str, topic: str, timeout_ms: int = 2500) -> list[dict[str, Any]]:
    from kafka import KafkaConsumer

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=timeout_ms,
        value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
    )
    records: list[dict[str, Any]] = []
    try:
        for msg in consumer:
            records.append(msg.value)
    finally:
        consumer.close()
    return records


def consume_kafka_to_silver_s3(cfg: LakehouseConfig) -> SilverLoadStats:
    """Drain Kafka topics, deduplicate by event_id, and write Silver Parquet to MinIO S3."""
    started = time.perf_counter()
    valid_msgs = _drain_topic(cfg.kafka_bootstrap, cfg.topic_valid)
    dlq_msgs = _drain_topic(cfg.kafka_bootstrap, cfg.topic_dlq)

    silver_uri = f"s3://{cfg.warehouse_bucket}/silver/f1_lap_telemetry.parquet"
    if not valid_msgs:
        return SilverLoadStats(
            consumed_valid=0,
            deduped_silver_rows=0,
            dlq_observed=len(dlq_msgs),
            s3_silver_uri=silver_uri,
            duration_ms=round((time.perf_counter() - started) * 1000, 2),
        )

    con = duckdb.connect(database=":memory:")
    try:
        _configure_duckdb_s3(con, cfg)
        with tempfile.TemporaryDirectory() as tmp_dir:
            raw_path = Path(tmp_dir) / "raw_valid.jsonl"
            raw_path.write_text(
                "\n".join(json.dumps(m) for m in valid_msgs) + "\n", encoding="utf-8"
            )
            escaped = str(raw_path.resolve()).replace("'", "''")
            con.execute(
                f"""
                CREATE TABLE silver_dedup AS
                SELECT
                    event_id,
                    session_id,
                    CAST(event_ts AS TIMESTAMP) AS event_ts,
                    UPPER(driver_code) AS driver_code,
                    CAST(lap_number AS INT) AS lap_number,
                    CAST(stint_number AS INT) AS stint_number,
                    CAST(speed_kmh AS DOUBLE) AS speed_kmh,
                    CAST(lap_time_s AS DOUBLE) AS lap_time_s,
                    UPPER(tire_compound) AS tire_compound,
                    CAST(tire_wear AS DOUBLE) AS tire_wear,
                    CURRENT_TIMESTAMP AS ingested_at
                FROM read_json_auto('{escaped}')
                QUALIFY ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY event_ts DESC) = 1
                """
            )
            dedup_row = con.execute("SELECT COUNT(*) FROM silver_dedup").fetchone()
            dedup_count = int(dedup_row[0]) if dedup_row else 0
            con.execute(f"COPY silver_dedup TO '{silver_uri}' (FORMAT PARQUET)")

            if dlq_msgs:
                dlq_uri = f"s3://{cfg.warehouse_bucket}/dlq/f1_telemetry_dlq.jsonl"
                dlq_path = Path(tmp_dir) / "dlq.jsonl"
                dlq_path.write_text(
                    "\n".join(json.dumps(m) for m in dlq_msgs) + "\n", encoding="utf-8"
                )
                escaped_dlq = str(dlq_path.resolve()).replace("'", "''")
                con.execute(
                    f"COPY (SELECT * FROM read_json_auto('{escaped_dlq}')) "
                    f"TO '{dlq_uri}' (FORMAT JSON)"
                )
    finally:
        con.close()

    return SilverLoadStats(
        consumed_valid=len(valid_msgs),
        deduped_silver_rows=dedup_count,
        dlq_observed=len(dlq_msgs),
        s3_silver_uri=silver_uri,
        duration_ms=round((time.perf_counter() - started) * 1000, 2),
    )
