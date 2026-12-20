"""Local DuckDB Medallion Silver/Gold analytics engine (mirrors dbt mart logic for fast testing)."""

from __future__ import annotations

import json
import tempfile
from pathlib import Path
from typing import Any

import duckdb


def build_stint_degradation_mart(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Compute Gold stint degradation metrics with idempotent event_id deduplication."""
    if not events:
        return []

    con = duckdb.connect(database=":memory:")
    try:
        with tempfile.TemporaryDirectory() as tmp_dir:
            ndjson_path = Path(tmp_dir) / "silver.jsonl"
            ndjson_path.write_text(
                "\n".join(json.dumps(e) for e in events) + "\n", encoding="utf-8"
            )
            escaped = str(ndjson_path.resolve()).replace("'", "''")
            rows = con.execute(
                f"""
                WITH dedup AS (
                    SELECT *
                    FROM read_json_auto('{escaped}')
                    QUALIFY ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY event_ts DESC) = 1
                )
                SELECT
                    session_id,
                    driver_code,
                    stint_number,
                    tire_compound,
                    COUNT(*) AS laps_in_stint,
                    ROUND(AVG(lap_time_s), 3) AS avg_lap_time_s,
                    ROUND(MIN(lap_time_s), 3) AS best_lap_time_s,
                    ROUND(MAX(tire_wear), 3) AS peak_tire_wear,
                    ROUND(MAX(lap_time_s) - MIN(lap_time_s), 3) AS stint_pace_drop_s
                FROM dedup
                GROUP BY 1, 2, 3, 4
                ORDER BY session_id, driver_code, stint_number
                """
            ).fetchall()
            cols = [desc[0] for desc in con.description]
            return [dict(zip(cols, r, strict=True)) for r in rows]
    finally:
        con.close()
