"""F1 telemetry producer (synthetic + real FastF1 replay) with O(1) datacontract-guard DLQ gate."""

from __future__ import annotations

import json
import random
import tempfile
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from datacontract_guard import DataContract, load_contract, split_dataset

DRIVERS = ("ALO", "SAI", "VER", "LEC", "NOR", "HAM")
COMPOUNDS = ("SOFT", "MEDIUM", "HARD")


@dataclass(slots=True)
class GateResult:
    """Split output and performance metrics of the pre-ingestion Data Contract gate."""

    valid_events: list[dict[str, Any]]
    dlq_events: list[dict[str, Any]]
    duration_ms: float = 0.0
    duckdb_calls: int = 0


def generate_telemetry_batch(
    count: int = 200,
    session_id: str = "2024_ESP_RACE",
    chaos_ratio: float = 0.15,
    seed: int = 42,
) -> list[dict[str, Any]]:
    """Generate realistic F1 lap telemetry events with optional fault injection."""
    rng = random.Random(seed)
    base_ts = datetime(2024, 6, 23, 13, 0, 0, tzinfo=UTC)
    events: list[dict[str, Any]] = []

    for idx in range(1, count + 1):
        lap = ((idx - 1) % 50) + 1
        stint = 1 if lap <= 18 else (2 if lap <= 38 else 3)
        compound = COMPOUNDS[(stint - 1) % len(COMPOUNDS)]
        wear = round(min(0.98, ((lap - 1) % 20) * 0.045 + rng.uniform(0.01, 0.04)), 3)
        lap_time = round(77.5 + wear * 2.6 + rng.uniform(-0.3, 0.4), 3)

        event: dict[str, Any] = {
            "event_id": f"EVT-{idx:06d}",
            "session_id": session_id,
            "event_ts": (base_ts + timedelta(seconds=idx * 15)).isoformat(),
            "driver_code": rng.choice(DRIVERS),
            "lap_number": lap,
            "stint_number": stint,
            "speed_kmh": round(rng.uniform(285.0, 338.0), 1),
            "lap_time_s": lap_time,
            "tire_compound": compound,
            "tire_wear": wear,
        }

        if rng.random() < chaos_ratio:
            fault = rng.choice(["negative_speed", "bad_compound", "overflow_wear", "null_driver"])
            if fault == "negative_speed":
                event["speed_kmh"] = -15.0
            elif fault == "bad_compound":
                event["tire_compound"] = "HYPER_SOFT"
            elif fault == "overflow_wear":
                event["tire_wear"] = 1.45
            elif fault == "null_driver":
                event["driver_code"] = None

        events.append(event)

    return events


def load_fastf1_telemetry(
    year: int = 2024,
    grand_prix: str = "Bahrain",
    session_type: str = "R",
    max_events: int = 500,
    cache_dir: str | Path = ".fastf1_cache",
) -> list[dict[str, Any]]:
    """Load real Formula 1 race laps via FastF1 and map them to the telemetry contract schema."""
    try:
        import fastf1
    except ImportError as exc:
        raise RuntimeError(
            "FastF1 is an optional dependency. Install it with: uv pip install fastf1"
        ) from exc

    cache_path = Path(cache_dir)
    cache_path.mkdir(parents=True, exist_ok=True)
    fastf1.Cache.enable_cache(str(cache_path))

    session = fastf1.get_session(year, grand_prix, session_type)
    session.load(telemetry=False, weather=False, messages=False)

    gp_code = grand_prix[:3].upper()
    session_id = f"{year}_{gp_code}_RACE"
    base_ts = session.date.replace(tzinfo=UTC) if session.date else datetime(year, 3, 2, tzinfo=UTC)

    laps = session.laps.dropna(subset=["LapTime", "Driver", "LapNumber", "Compound"]).head(
        max_events
    )
    events: list[dict[str, Any]] = []
    for idx, row in enumerate(laps.itertuples(index=False), start=1):
        lap_s = round(row.LapTime.total_seconds(), 3)
        tyre_life = float(getattr(row, "TyreLife", 1.0) or 1.0)
        est_wear = round(min(1.0, max(0.0, tyre_life / 35.0)), 3)
        speed = float(getattr(row, "SpeedST", 310.0) or 310.0)
        events.append(
            {
                "event_id": f"EVT-{idx:06d}",
                "session_id": session_id,
                "event_ts": (base_ts + timedelta(seconds=idx * 2)).isoformat(),
                "driver_code": str(row.Driver)[:3].upper(),
                "lap_number": int(row.LapNumber),
                "stint_number": int(getattr(row, "Stint", 1) or 1),
                "speed_kmh": round(speed, 1),
                "lap_time_s": lap_s,
                "tire_compound": str(row.Compound).upper(),
                "tire_wear": est_wear,
            }
        )
    return events


def route_with_contract_gate(
    events: list[dict[str, Any]],
    contract: DataContract,
) -> GateResult:
    """Split valid vs. DLQ records in a single O(1) DuckDB SQL predicate-pushdown pass."""
    if not events:
        return GateResult(valid_events=[], dlq_events=[], duration_ms=0.0, duckdb_calls=0)

    with tempfile.TemporaryDirectory() as tmp_dir:
        batch_file = Path(tmp_dir) / "batch.jsonl"
        batch_file.write_text("\n".join(json.dumps(e) for e in events) + "\n", encoding="utf-8")
        res = split_dataset(contract, batch_file)

    return GateResult(
        valid_events=res.valid_rows,
        dlq_events=res.dlq_rows,
        duration_ms=res.duration_ms,
        duckdb_calls=res.duckdb_scans,
    )


def publish_to_kafka(
    bootstrap_servers: str,
    contract_path: str | Path,
    valid_topic: str = "f1.telemetry.raw",
    dlq_topic: str = "f1.telemetry.dlq",
    count: int = 200,
    chaos_ratio: float = 0.15,
    seed: int = 42,
    source: str = "synthetic",
    year: int = 2024,
    grand_prix: str = "Bahrain",
) -> GateResult:
    """Publish contract-validated telemetry events to Kafka/Redpanda with DLQ isolation."""
    from kafka import KafkaProducer

    contract = load_contract(contract_path)
    if source == "fastf1":
        batch = load_fastf1_telemetry(year=year, grand_prix=grand_prix, max_events=count)
    else:
        batch = generate_telemetry_batch(count=count, chaos_ratio=chaos_ratio, seed=seed)
    result = route_with_contract_gate(batch, contract)

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
    )
    try:
        for ev in result.valid_events:
            producer.send(valid_topic, key=str(ev["driver_code"]), value=ev)
        for bad in result.dlq_events:
            key = str(bad["raw_payload"].get("event_id", "unknown"))
            producer.send(dlq_topic, key=key, value=bad)
        producer.flush()
    finally:
        producer.close()

    return result
