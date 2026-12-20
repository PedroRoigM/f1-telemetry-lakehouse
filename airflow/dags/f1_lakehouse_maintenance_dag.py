"""Airflow DAG: Iceberg compaction, snapshot expiration, dbt Gold build, and quality gate."""

from __future__ import annotations

from datetime import datetime, timedelta

try:
    from airflow.operators.bash import BashOperator

    from airflow import DAG
except ImportError:  # Allows importing/linting DAG metadata without full Airflow install
    DAG = None  # type: ignore[assignment]
    BashOperator = None  # type: ignore[assignment]

DEFAULT_ARGS = {
    "owner": "data-platform",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

ICEBERG_MAINTENANCE_SQL = """
CALL lakehouse.system.rewrite_data_files(table => 'silver.f1_lap_telemetry');
CALL lakehouse.system.expire_snapshots(
    table => 'silver.f1_lap_telemetry',
    older_than => TIMESTAMP 'NOW() - INTERVAL 7 DAYS'
);
"""

if DAG is not None and BashOperator is not None:
    with DAG(
        dag_id="f1_lakehouse_maintenance_and_gold",
        default_args=DEFAULT_ARGS,
        description=(
            "Compact Iceberg Silver tables, rebuild dbt Gold marts, "
            "and enforce data contracts."
        ),
        schedule="0 */6 * * *",
        start_date=datetime(2026, 1, 1),
        catchup=False,
        tags=["lakehouse", "iceberg", "dbt", "f1-telemetry"],
    ) as dag:
        contract_gate = BashOperator(
            task_id="datacontract_guard_gate",
            bash_command=(
                "datacontract-guard check contracts/f1_telemetry.yaml "
                "data/latest_silver_sample.parquet --format markdown"
            ),
        )

        iceberg_compact = BashOperator(
            task_id="iceberg_compaction_and_expire",
            bash_command=f'spark-sql -e "{ICEBERG_MAINTENANCE_SQL.strip()}"',
        )

        dbt_build = BashOperator(
            task_id="dbt_build_gold_marts",
            bash_command="cd dbt_project && dbt build --target prod",
        )

        contract_gate >> iceberg_compact >> dbt_build
