"""Comprehensive tests for f1-telemetry-lakehouse (gate, binary-split DLQ, marts, IaC)."""

from __future__ import annotations

from pathlib import Path

from datacontract_guard import load_contract

from f1_lakehouse.config import LakehouseConfig
from f1_lakehouse.producer import generate_telemetry_batch, route_with_contract_gate
from f1_lakehouse.transforms import build_stint_degradation_mart

ROOT = Path(__file__).resolve().parents[1]
CONTRACT_PATH = ROOT / "contracts" / "f1_telemetry.yaml"


def test_clean_batch_uses_single_duckdb_fast_path_scan() -> None:
    contract = load_contract(CONTRACT_PATH)
    events = generate_telemetry_batch(count=100, chaos_ratio=0.0, seed=7)
    result = route_with_contract_gate(events, contract)
    assert len(result.valid_events) == 100
    assert len(result.dlq_events) == 0
    assert result.duckdb_calls == 1


def test_empty_batch_is_noop() -> None:
    contract = load_contract(CONTRACT_PATH)
    result = route_with_contract_gate([], contract)
    assert result.valid_events == []
    assert result.dlq_events == []
    assert result.duckdb_calls == 0


def test_chaos_batch_single_pass_pushdown_isolates_corrupt_events() -> None:
    contract = load_contract(CONTRACT_PATH)
    events = generate_telemetry_batch(count=500, chaos_ratio=0.15, seed=42)
    result = route_with_contract_gate(events, contract)
    assert len(result.valid_events) == 435
    assert len(result.dlq_events) == 65
    # Single vectorized DuckDB SQL predicate-pushdown pass regardless of fault density
    assert result.duckdb_calls == 1
    assert result.duration_ms < 500.0
    for bad in result.dlq_events:
        assert "raw_payload" in bad
        assert len(bad["dlq_reason"]) >= 1


def test_gold_stint_mart_deduplicates_idempotently() -> None:
    sample = [
        {
            "event_id": "EVT-000001",
            "session_id": "2024_ESP_RACE",
            "event_ts": "2024-06-23T13:00:15+00:00",
            "driver_code": "ALO",
            "lap_number": 1,
            "stint_number": 1,
            "speed_kmh": 318.2,
            "lap_time_s": 78.100,
            "tire_compound": "SOFT",
            "tire_wear": 0.12,
        },
        {
            "event_id": "EVT-000001",
            "session_id": "2024_ESP_RACE",
            "event_ts": "2024-06-23T13:00:20+00:00",
            "driver_code": "ALO",
            "lap_number": 1,
            "stint_number": 1,
            "speed_kmh": 318.2,
            "lap_time_s": 78.100,
            "tire_compound": "SOFT",
            "tire_wear": 0.12,
        },
        {
            "event_id": "EVT-000002",
            "session_id": "2024_ESP_RACE",
            "event_ts": "2024-06-23T13:01:35+00:00",
            "driver_code": "ALO",
            "lap_number": 2,
            "stint_number": 1,
            "speed_kmh": 316.0,
            "lap_time_s": 79.600,
            "tire_compound": "SOFT",
            "tire_wear": 0.25,
        },
    ]
    marts = build_stint_degradation_mart(sample)
    assert len(marts) == 1
    row = marts[0]
    assert row["laps_in_stint"] == 2
    assert row["best_lap_time_s"] == 78.1
    assert row["peak_tire_wear"] == 0.25
    assert row["stint_pace_drop_s"] == 1.5


def test_config_paths_and_terraform_exist() -> None:
    cfg = LakehouseConfig.from_env(ROOT)
    assert cfg.contract_path.exists()
    assert (cfg.dbt_project_dir / "dbt_project.yml").exists()
    tf_main = (ROOT / "infra" / "terraform" / "main.tf").read_text(encoding="utf-8")
    assert "aws_s3_bucket" in tf_main
    assert "aws_glue_catalog_database" in tf_main
    assert "aws_athena_workgroup" in tf_main
