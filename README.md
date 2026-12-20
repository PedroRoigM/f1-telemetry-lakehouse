# f1-telemetry-lakehouse

> **Production-grade real-time F1 telemetry streaming & Medallion Data Lakehouse** — ingests high-frequency race telemetry through a **Data Contract + Dead-Letter Queue gate** (`datacontract-guard`), streams via **Kafka/Redpanda**, lands deduplicated Silver Parquet/Iceberg on **S3-compatible object storage (RustFS)**, builds & tests Gold marts in **dbt Core**, orchestrates compaction/hygiene in **Apache Airflow**, and provisions cloud storage/catalog via **AWS Terraform**.

[![CI](https://img.shields.io/github/actions/workflow/status/PedroRoigM/f1-telemetry-lakehouse/ci.yml?label=CI)](https://github.com/PedroRoigM/f1-telemetry-lakehouse/actions)
[![Python 3.11–3.13](https://img.shields.io/badge/Python-3.11%E2%80%933.13-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![dbt Core 1.12](https://img.shields.io/badge/dbt-1.12-FF694B?logo=dbt&logoColor=white)](https://docs.getdbt.com/)
[![License: MIT](https://img.shields.io/badge/License-MIT-0F766E.svg)](./LICENSE)

[Architecture](#architecture) · [Quickstart](#quickstart) · [Verified E2E Results](#verified-local-e2e-results) · [Technical Decisions](#technical-decisions) · [What Broke & How I Fixed It](#what-broke--how-i-fixed-it)

---

## Architecture

```mermaid
flowchart LR
    GEN["F1 Telemetry Producer<br/>(Chaos Fault Injection)"] --> GATE["datacontract-guard Gate<br/>(Binary-Split DLQ Isolation)"]
    GATE -- "Contract Violation" --> DLQ["Kafka DLQ Topic<br/>(f1.telemetry.dlq)"]
    GATE -- "Valid Telemetry" --> K["Kafka / Redpanda<br/>(f1.telemetry.raw)"]
    K --> SIL["Silver Ingestion<br/>(PySpark Iceberg / DuckDB S3)"]
    SIL --> S3["S3 Lakehouse (RustFS / AWS S3)<br/>silver/ · dlq/ · gold/"]
    S3 --> DBT["dbt Core (1.12)<br/>stg -> fct -> mart + 11 Data Tests"]
    AF["Apache Airflow DAG"] -. "Compaction, Snapshot Expiry,<br/>Contract Gate & dbt build" .-> S3
    AF -.-> DBT
    TF["AWS Terraform IaC<br/>(S3 + Glue Catalog + Athena)"] -. "Cloud Target" .-> S3
```

---

## Quickstart

### 1. Run local unit & contract-gate tests (zero Docker required)
```bash
git clone https://github.com/PedroRoigM/f1-telemetry-lakehouse.git
cd f1-telemetry-lakehouse
uv sync --python 3.12 --extra dev
uv run ruff check src tests airflow
uv run pytest --cov=f1_lakehouse --cov-report=term-missing
```

### 2. Run the full live streaming Lakehouse end-to-end (Docker + Redpanda + RustFS S3 + dbt)
```bash
cp .env.example .env
docker compose up -d

# Full E2E: Produce 500 events (15% chaos) -> O(1) DLQ Gate -> Redpanda -> S3 Silver -> dbt Gold -> S3 Gold
uv run f1-lakehouse run-e2e --count 500 --chaos 0.15

# Optional: Replay real 2024 Formula 1 race telemetry via FastF1 (requires: uv pip install fastf1)
uv run f1-lakehouse produce --source fastf1 --year 2024 --gp Bahrain --count 500

# Inspect live UIs:
# Redpanda Console: http://localhost:8080
# RustFS S3 Console: http://localhost:9001
# Iceberg REST Catalog: http://localhost:8181
```

---

## Verified Local E2E Results

Measured locally on Apple Silicon (macOS, Docker `aarch64`, Python 3.12, `dbt 1.12.8`, `duckdb 2.0.1`):

| Pipeline Stage | Observed Result |
| :--- | :--- |
| **Chaos Gate v0.1 (binary split) vs. v0.2 (`O(1)` SQL pushdown)** | **`11,107 ms` (445 scans) → `37.2 ms` (1 scan) — `298×` speedup** on 500 events @ 15% chaos (`435` valid / `65` DLQ) |
| **Idempotency under 4x Kafka Replay** | `1,740` replayed Kafka messages deduplicated into **exact `435` unique Silver rows** (`0` duplicates) |
| **dbt Build (Staging + Fact + Gold Mart + Tests)** | **`PASS=14 WARN=0 ERROR=0`** (1 view, 2 tables, 11 data tests) in **`0.42s`** |
| **S3 Warehouse Artifacts Verified** | `silver/f1_lap_telemetry.parquet` (14.0 KiB) · `gold/mart_stint_degradation.parquet` (2.3 KiB) · `dlq/f1_telemetry_dlq.jsonl` (69.7 KiB) |

---

## Technical Decisions

- **Why `datacontract-guard` as a pre-ingestion gate?** Enforcing versioned YAML Data Contracts (`contracts/f1_telemetry.yaml`) isolates malformed telemetry (negative speed, invalid compound enums, `tire_wear > 1.0`, null driver codes) into `f1.telemetry.dlq` with structured violation diagnostics before corrupt rows enter Silver. Clean batches validate in `O(1)` DuckDB scan; faulty batches isolate bad records via binary splitting.
- **Why RustFS instead of MinIO for local S3?** MinIO retired free public container images on Docker Hub and Quay.io (`401 Unauthorized`), so the local compose stack runs **RustFS** (`rustfs/rustfs:latest`, Apache 2.0, ARM64-native S3 API + Console) initialized via standard `amazon/aws-cli`, keeping 100% parity with the AWS Terraform deployment (`infra/terraform/`).
- **Why dual execution paths (DuckDB local + PySpark Iceberg cluster)?** Local development and CI verify contracts, deduplication, and `dbt` Gold models in sub-second runs without spinning up a JVM Spark cluster, while `src/f1_lakehouse/spark_streaming.py` + `tabulario/iceberg-rest` provide the Spark Structured Streaming (`withWatermark` + Iceberg) path for distributed workloads.
- **Why Airflow for maintenance & dbt (not for running Spark Streaming)?** Continuous streaming belongs to long-lived consumers; Airflow (`airflow/dags/f1_lakehouse_maintenance_dag.py`) schedules Iceberg small-file compaction (`rewrite_data_files`), snapshot expiration, contract gates, and `dbt build`.

---

## What Broke & How I Fixed It

1. **MinIO Public Registry Shutdown (`401 Unauthorized`):** Both `minio/minio` and `quay.io/minio/minio` rejected anonymous pulls during local stack bootstrap. Migrated the S3 layer to **RustFS** + `amazon/aws-cli` bucket initialization with zero changes to S3/DuckDB client code.
2. **S3 Bucket Creation `InvalidLocationConstraint`:** RustFS enforces `us-east-1` as its default server region when creating buckets without explicit server region overrides. Standardized `us-east-1` across `s3-init`, DuckDB `httpfs`, and `dbt_project/profiles.yml`.
3. **High-Chaos Gate Overhead (`O(k log N)` → `O(1)` `298×` speedup):** Binary splitting isolated 65 scattered faults across 500 events in 445 DuckDB scans (`11,107 ms`). Implemented single-pass vectorized SQL predicate pushdown (`list_filter(..., lambda x: x IS NOT NULL)` + `COUNT(*) OVER (PARTITION BY ...)` window uniqueness) in `datacontract-guard` v0.2 (`split_dataset`), cutting gate latency by **99.66% to `37.2 ms`** in a single DuckDB scan.
4. **DuckDB 2.0 Lambda Syntax Migration:** DuckDB 2.0 deprecated `x -> ...` arrow lambdas (`BinderException`); updated `datacontract-guard` v0.2 to the standard `lambda x: ...` syntax.
5. **dbt 1.12 Generic Test Deprecation:** Migrated `accepted_values` parameters under `arguments:` in `dbt_project/models/marts/schema.yml` and pinned `cwd=dbt_project` so `dbt build` runs with `WARN=0`.

---

## License

Released under the [MIT License](./LICENSE).
