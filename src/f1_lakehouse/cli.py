"""Typer CLI for running the F1 Telemetry Lakehouse pipeline end-to-end."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path
from typing import Annotated, Literal

import duckdb
import typer
from rich.console import Console
from rich.table import Table

from f1_lakehouse.config import LakehouseConfig
from f1_lakehouse.producer import publish_to_kafka
from f1_lakehouse.silver_consumer import _configure_duckdb_s3, consume_kafka_to_silver_s3

app = typer.Typer(
    name="f1-lakehouse",
    help="F1 Telemetry Streaming & Medallion Data Lakehouse CLI.",
    add_completion=False,
)
console = Console()


@app.command()
def produce(
    count: Annotated[int, typer.Option("--count", "-n", help="Telemetry events to emit.")] = 300,
    chaos: Annotated[
        float, typer.Option("--chaos", help="Injected fault ratio (synthetic source).")
    ] = 0.15,
    seed: Annotated[int, typer.Option("--seed", help="Random seed for reproducibility.")] = 42,
    source: Annotated[
        Literal["synthetic", "fastf1"],
        typer.Option("--source", help="Telemetry source: synthetic chaos or real FastF1 race."),
    ] = "synthetic",
    year: Annotated[int, typer.Option("--year", help="F1 season year (FastF1 mode).")] = 2024,
    gp: Annotated[str, typer.Option("--gp", help="Grand Prix name (FastF1 mode).")] = "Bahrain",
) -> None:
    """Generate/replay telemetry, enforce O(1) datacontract-guard gate, publish to Kafka + DLQ."""
    cfg = LakehouseConfig.from_env()
    res = publish_to_kafka(
        bootstrap_servers=cfg.kafka_bootstrap,
        contract_path=cfg.contract_path,
        valid_topic=cfg.topic_valid,
        dlq_topic=cfg.topic_dlq,
        count=count,
        chaos_ratio=chaos,
        seed=seed,
        source=source,
        year=year,
        grand_prix=gp,
    )
    total = len(res.valid_events) + len(res.dlq_events)
    console.print(
        f"[bold green]Produced {total} events ({source})[/bold green] -> "
        f"[cyan]{len(res.valid_events)} valid[/cyan] ({cfg.topic_valid}) | "
        f"[yellow]{len(res.dlq_events)} isolated to DLQ[/yellow] ({cfg.topic_dlq}) | "
        f"gate={res.duration_ms:.1f} ms ({res.duckdb_calls} DuckDB scan)"
    )


@app.command("consume-silver")
def consume_silver() -> None:
    """Drain Kafka topics, deduplicate by event_id, and land Silver Parquet on S3/MinIO."""
    cfg = LakehouseConfig.from_env()
    stats = consume_kafka_to_silver_s3(cfg)
    console.print(
        f"[bold green]Silver landed[/bold green] -> {stats.s3_silver_uri} "
        f"({stats.deduped_silver_rows} deduped rows from {stats.consumed_valid} Kafka msgs, "
        f"{stats.dlq_observed} DLQ records, {stats.duration_ms:.1f} ms)"
    )


@app.command("build-gold")
def build_gold() -> None:
    """Run real dbt build (staging + Gold marts + data quality tests) over MinIO S3 Silver."""
    cfg = LakehouseConfig.from_env()
    dbt_bin = Path(sys.executable).parent / "dbt"
    cmd = [
        str(dbt_bin),
        "build",
        "--project-dir",
        str(cfg.dbt_project_dir),
        "--profiles-dir",
        str(cfg.dbt_project_dir),
    ]
    proc = subprocess.run(cmd, cwd=cfg.dbt_project_dir, check=False)
    if proc.returncode != 0:
        raise typer.Exit(code=proc.returncode)


@app.command()
def status() -> None:
    """Inspect Gold stint degradation metrics stored in the local Lakehouse warehouse."""
    cfg = LakehouseConfig.from_env()
    db_path = cfg.dbt_project_dir / "lakehouse_gold.duckdb"
    if not db_path.exists():
        console.print("[yellow]No Gold warehouse built yet. Run `f1-lakehouse run-e2e`.[/yellow]")
        raise typer.Exit(code=1)

    con = duckdb.connect(str(db_path), read_only=True)
    try:
        rows = con.execute(
            """
            SELECT session_id, driver_code, stint_number, tire_compound,
                   laps_in_stint, avg_lap_time_s, best_lap_time_s,
                   peak_tire_wear, stint_pace_drop_s
            FROM mart_stint_degradation
            ORDER BY stint_number, avg_lap_time_s
            LIMIT 12
            """
        ).fetchall()
    finally:
        con.close()

    table = Table(title="Gold Mart: mart_stint_degradation (Top 12 Stints)")
    for col in [
        "Session",
        "Driver",
        "Stint",
        "Compound",
        "Laps",
        "Avg (s)",
        "Best (s)",
        "Peak Wear",
        "Pace Drop (s)",
    ]:
        table.add_column(col)
    for r in rows:
        table.add_row(*[str(x) for x in r])
    console.print(table)


@app.command("run-e2e")
def run_e2e(
    count: Annotated[int, typer.Option("--count", "-n")] = 300,
    chaos: Annotated[float, typer.Option("--chaos")] = 0.15,
) -> None:
    """Run full local E2E pipeline: Produce + DLQ Gate -> Kafka -> MinIO S3 Silver -> dbt Gold."""
    produce(count=count, chaos=chaos, seed=42)
    consume_silver()
    build_gold()

    # Export Gold mart Parquet back to MinIO S3 so the entire Medallion stack lives in S3
    cfg = LakehouseConfig.from_env()
    db_path = cfg.dbt_project_dir / "lakehouse_gold.duckdb"
    gold_uri = f"s3://{cfg.warehouse_bucket}/gold/mart_stint_degradation.parquet"
    con = duckdb.connect(str(db_path))
    try:
        _configure_duckdb_s3(con, cfg)
        con.execute(f"COPY mart_stint_degradation TO '{gold_uri}' (FORMAT PARQUET)")
    finally:
        con.close()
    console.print(f"[bold green]Gold Parquet exported[/bold green] -> {gold_uri}")
    status()
