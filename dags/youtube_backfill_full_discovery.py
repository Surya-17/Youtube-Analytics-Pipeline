from datetime import datetime, timedelta, timezone
import os

from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_DIR = os.getenv("AIRFLOW_PROJECT_DIR", "/opt/airflow/project")
PYTHON_BIN = os.getenv("AIRFLOW_PYTHON_BIN", "python")
PIPELINE_DB_PATH = os.getenv("PIPELINE_DB_PATH", f"{PROJECT_DIR}/data/duckdb/youtube.duckdb")
YOUTUBE_API_POOL = os.getenv("YOUTUBE_API_POOL", "default_pool")

with DAG(
    dag_id="youtube_backfill_full_discovery",
    description="Manual full-history discovery backfill (no cap)",
    start_date=datetime(2026, 2, 15, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "retry_exponential_backoff": True,
    },
    tags=["youtube", "discovery", "backfill"],
) as dag:
    discover_all_videos = BashOperator(
        task_id="discover_all_videos",
        bash_command=(
            f"cd {PROJECT_DIR} && MAX_VIDEOS_PER_CHANNEL=0 "
            f"PIPELINE_DB_PATH={PIPELINE_DB_PATH} {PYTHON_BIN} -m src.discover_videos"
        ),
        pool=YOUTUBE_API_POOL,
    )
