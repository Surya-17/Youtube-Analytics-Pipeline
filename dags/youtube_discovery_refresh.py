from datetime import datetime, timedelta, timezone
import os

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

PROJECT_DIR = os.getenv("AIRFLOW_PROJECT_DIR", "/opt/airflow/project")
PYTHON_BIN = os.getenv("AIRFLOW_PYTHON_BIN", "python")
PIPELINE_DB_PATH = os.getenv("PIPELINE_DB_PATH", f"{PROJECT_DIR}/data/duckdb/youtube.duckdb")
YOUTUBE_API_POOL = os.getenv("YOUTUBE_API_POOL", "default_pool")
DISCOVERY_CAP = os.getenv("MAX_VIDEOS_PER_CHANNEL", "300")

with DAG(
    dag_id="youtube_discovery_refresh",
    description="Refresh channel_video_map using latest-window discovery",
    start_date=datetime(2026, 2, 15, tzinfo=timezone.utc),
    schedule="30 2 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 3,
        "retry_delay": timedelta(minutes=3),
        "retry_exponential_backoff": True,
    },
    tags=["youtube", "discovery"],
) as dag:
    discover_videos = BashOperator(
        task_id="discover_videos",
        bash_command=(
            f"cd {PROJECT_DIR} && MAX_VIDEOS_PER_CHANNEL={DISCOVERY_CAP} "
            f"PIPELINE_DB_PATH={PIPELINE_DB_PATH} {PYTHON_BIN} -m src.discover_videos"
        ),
        pool=YOUTUBE_API_POOL,
    )

    trigger_daily_pipeline = TriggerDagRunOperator(
        task_id="trigger_daily_pipeline",
        trigger_dag_id="youtube_daily_pipeline",
        wait_for_completion=False,
        reset_dag_run=False,
    )

    discover_videos >> trigger_daily_pipeline

