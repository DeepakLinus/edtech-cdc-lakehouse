"""Daily Iceberg upkeep: merge small files and expire old snapshots.

Gold is skipped because dbt rebuilds it on every run.
"""
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

REPO = str(Path(__file__).resolve().parents[1])
TABLES = [
    "bronze.cdc_events",
    "silver.counsellors",
    "silver.courses",
    "silver.students",
    "silver.leads",
    "silver.demo_sessions",
    "silver.enrollments",
    "silver.payments",
]

with DAG(
    dag_id="iceberg_maintenance",
    # 03:00 IST, half an hour away from the hourly pipeline, which stops Trino.
    schedule="30 21 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={
        "cwd": REPO,
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
        "execution_timeout": timedelta(minutes=10),
    },
    tags=["lakehouse"],
) as dag:
    previous = BashOperator(
        task_id="start_trino",
        bash_command=(
            "docker compose up -d trino && timeout 180 bash -c "
            "'until docker compose exec -T trino trino --execute \"SELECT 1\" "
            ">/dev/null 2>&1; do sleep 3; done'"
        ),
    )
    for table in TABLES:
        sql = (
            f"ALTER TABLE lake.{table} EXECUTE optimize; "
            f"ALTER TABLE lake.{table} EXECUTE expire_snapshots(retention_threshold => '7d')"
        )
        task = BashOperator(
            task_id=f"maintain_{table.replace('.', '_')}",
            bash_command=f'docker compose exec -T trino trino --execute "{sql}"',
        )
        previous >> task
        previous = task
