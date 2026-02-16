from datetime import datetime, timedelta, timezone
import os

import duckdb
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

PROJECT_DIR = os.getenv("AIRFLOW_PROJECT_DIR", "/opt/airflow/project")
PYTHON_BIN = os.getenv("AIRFLOW_PYTHON_BIN", "python")
PIPELINE_DB_PATH = os.getenv("PIPELINE_DB_PATH", f"{PROJECT_DIR}/data/duckdb/youtube.duckdb")
YOUTUBE_API_POOL = os.getenv("YOUTUBE_API_POOL", "default_pool")
VIDEO_SNAPSHOT_MIN_ROWS = int(os.getenv("VIDEO_SNAPSHOT_MIN_ROWS", "100"))


def _assert_channel_snapshot_rows() -> None:
    today = datetime.now(timezone.utc).date()
    conn = duckdb.connect(PIPELINE_DB_PATH, read_only=True)
    try:
        cnt = conn.execute(
            "SELECT COUNT(*) FROM raw.channel_snapshot WHERE snapshot_date = ?", [today]
        ).fetchone()[0]
    finally:
        conn.close()

    if cnt <= 0:
        raise ValueError(f"raw.channel_snapshot has no rows for {today}")


def _assert_video_snapshot_rows() -> None:
    today = datetime.now(timezone.utc).date()
    conn = duckdb.connect(PIPELINE_DB_PATH, read_only=True)
    try:
        cnt = conn.execute(
            "SELECT COUNT(*) FROM raw.video_snapshot WHERE snapshot_date = ?", [today]
        ).fetchone()[0]
    finally:
        conn.close()

    if cnt < VIDEO_SNAPSHOT_MIN_ROWS:
        raise ValueError(
            f"raw.video_snapshot rows for {today} below threshold: {cnt} < {VIDEO_SNAPSHOT_MIN_ROWS}"
        )


with DAG(
    dag_id="youtube_daily_pipeline",
    description="Daily YouTube snapshots and analytics builds",
    start_date=datetime(2026, 2, 15, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
        "retry_exponential_backoff": True,
    },
    tags=["youtube", "duckdb", "daily"],
) as dag:
    snapshot_channels = BashOperator(
        task_id="snapshot_channels",
        bash_command=f"cd {PROJECT_DIR} && {PYTHON_BIN} -m src.snapshot_channels",
        env={"PIPELINE_DB_PATH": PIPELINE_DB_PATH},
        retries=4,
        retry_delay=timedelta(minutes=3),
        retry_exponential_backoff=True,
        pool=YOUTUBE_API_POOL,
    )

    snapshot_videos = BashOperator(
        task_id="snapshot_videos",
        bash_command=f"cd {PROJECT_DIR} && {PYTHON_BIN} -m src.snapshot_videos",
        env={"PIPELINE_DB_PATH": PIPELINE_DB_PATH},
        retries=5,
        retry_delay=timedelta(minutes=3),
        retry_exponential_backoff=True,
        pool=YOUTUBE_API_POOL,
    )

    dq_channel_snapshot_rows = PythonOperator(
        task_id="dq_channel_snapshot_rows",
        python_callable=_assert_channel_snapshot_rows,
        retries=1,
    )

    dq_video_snapshot_rows = PythonOperator(
        task_id="dq_video_snapshot_rows",
        python_callable=_assert_video_snapshot_rows,
        retries=1,
    )

    build_dim_date = BashOperator(
        task_id="build_dim_date",
        bash_command=f"cd {PROJECT_DIR} && {PYTHON_BIN} -m src.build_dim_date",
        env={"PIPELINE_DB_PATH": PIPELINE_DB_PATH},
        retries=1,
    )

    build_dim_channel = BashOperator(
        task_id="build_dim_channel",
        bash_command=f"cd {PROJECT_DIR} && {PYTHON_BIN} -m src.build_dim_channel",
        env={"PIPELINE_DB_PATH": PIPELINE_DB_PATH},
        retries=1,
    )

    build_dim_video = BashOperator(
        task_id="build_dim_video",
        bash_command=f"cd {PROJECT_DIR} && {PYTHON_BIN} -m src.build_dim_video",
        env={"PIPELINE_DB_PATH": PIPELINE_DB_PATH},
        retries=1,
    )

    build_fact_video_daily = BashOperator(
        task_id="build_fact_video_daily",
        bash_command=f"cd {PROJECT_DIR} && {PYTHON_BIN} -m src.build_fact_video_daily",
        env={"PIPELINE_DB_PATH": PIPELINE_DB_PATH},
        retries=2,
    )

    build_fact_channel_daily = BashOperator(
        task_id="build_fact_channel_daily",
        bash_command=f"cd {PROJECT_DIR} && {PYTHON_BIN} -m src.build_fact_channel_daily",
        env={"PIPELINE_DB_PATH": PIPELINE_DB_PATH},
        retries=2,
    )

    snapshot_channels >> snapshot_videos
    snapshot_channels >> dq_channel_snapshot_rows
    snapshot_videos >> dq_video_snapshot_rows
    [dq_channel_snapshot_rows, dq_video_snapshot_rows] >> build_dim_date
    build_dim_date >> build_dim_channel >> build_dim_video >> build_fact_video_daily >> build_fact_channel_daily
