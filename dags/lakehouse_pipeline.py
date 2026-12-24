"""Hourly run: Bronze -> Silver -> reconcile -> dbt Gold.

Gold is only rebuilt when every Silver row matches Postgres.
"""
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

REPO = str(Path(__file__).resolve().parents[1])


def spark_job(name, **kwargs):
    return BashOperator(
        task_id=name,
        bash_command=f"docker compose run --rm -T spark /app/{name}.py",
        **kwargs,
    )


with DAG(
    dag_id="lakehouse_pipeline",
    schedule="@hourly",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "cwd": REPO,
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
        "execution_timeout": timedelta(minutes=15),
    },
    tags=["lakehouse"],
) as dag:
    # Spark and Trino do not fit in 8 GB together, so Trino waits its turn.
    prepare = BashOperator(
        task_id="prepare",
        bash_command="docker compose up -d --wait && docker compose stop trino",
    )
    bronze = spark_job("bronze")
    silver = spark_job("silver")
    # A mismatch is a data problem, so retrying would not help.
    reconcile = spark_job("reconcile", retries=0)
    start_trino = BashOperator(
        task_id="start_trino",
        bash_command=(
            "docker compose up -d trino && timeout 180 bash -c "
            "'until docker compose exec -T trino trino --execute \"SELECT 1\" "
            ">/dev/null 2>&1; do sleep 3; done'"
        ),
    )
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command="cd transform && ../.venv-dbt/bin/dbt build --profiles-dir .",
    )

    prepare >> bronze >> silver >> reconcile >> start_trino >> dbt_build
