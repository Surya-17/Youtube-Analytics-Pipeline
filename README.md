# YouTube Pipeline (DuckDB)

This project builds a small YouTube data warehouse in DuckDB using:
- `raw` snapshot tables (data collection layer)
- `analytics` dimensions/facts (reporting layer)

## What Has Been Built So Far

- Raw schema initialization (`raw.channel_snapshot`, `raw.channel_video_map`, `raw.video_snapshot`)
- Analytics schema initialization (`analytics.dim_*`, `analytics.fact_*`)
- Channel config resolution from YouTube handles into `config/channels.yaml`
- Daily snapshot ingestion for channels and videos
- Analytics table builders:
  - `dim_date`
  - `dim_channel`
  - `dim_video`
  - `fact_video_daily`
  - `fact_channel_daily`

## Script Purposes (By File)

- `src/init_duckdb.py`: Creates DuckDB file and `raw` schema/tables.
- `src/resolve_channels.py`: Resolves channel handles to channel metadata and writes `config/channels.yaml`.
- `src/discover_videos.py`: Reads uploads playlists from `config/channels.yaml` and upserts video IDs into `raw.channel_video_map`.
- `src/snapshot_channels.py`: Fetches current channel metadata and snapshots it into `raw.channel_snapshot` (delete+reinsert for today).
- `src/snapshot_videos.py`: Fetches current video metadata for discovered video IDs and snapshots it into `raw.video_snapshot` (delete+reinsert for today).
- `src/init_analytics.py`: Executes analytics DDL from `sql/ddl_analytics_duckdb.sql`.
- `src/build_dim_date.py`: Rebuilds `analytics.dim_date` from min/max snapshot dates.
- `src/build_dim_channel.py`: Builds SCD1 channel dimension from latest channel snapshots.
- `src/build_dim_video.py`: Builds SCD1 video dimension from latest video snapshots.
- `src/build_fact_video_daily.py`: Rebuilds daily video fact with day-over-day deltas.
- `src/build_fact_channel_daily.py`: Rebuilds daily channel fact with day-over-day deltas.

## Execution Order and Why It Matters

Run scripts in this order. Each step depends on outputs from earlier steps.

1. `python src/init_duckdb.py`  
Creates `data/duckdb/youtube.duckdb` and `raw` tables.  
Without this, all later raw writes fail.

2. `python src/resolve_channels.py`  
Builds `config/channels.yaml` from handles.  
Without this file, channel/video discovery scripts do not know what channels to process.

3. `python src/discover_videos.py`  
Populates `raw.channel_video_map` using uploads playlists.  
`snapshot_videos.py` depends on this table for video IDs.

4. `python src/snapshot_channels.py`  
Writes today’s channel snapshot into `raw.channel_snapshot`.  
Feeds `build_dim_channel.py`, `build_dim_date.py`, and `build_fact_channel_daily.py`.

5. `python src/snapshot_videos.py`  
Writes today’s video snapshot into `raw.video_snapshot`.  
Feeds `build_dim_video.py`, `build_dim_date.py`, and `build_fact_video_daily.py`.

6. `python src/init_analytics.py`  
Creates analytics schema/tables if missing.  
Must be run before building dimensions/facts.

7. `python src/build_dim_date.py`  
Builds calendar dimension based on snapshot date range.

8. `python src/build_dim_channel.py`  
Builds latest channel attributes for joins in analytics queries.

9. `python src/build_dim_video.py`  
Builds latest video attributes for joins in analytics queries.

10. `python src/build_fact_video_daily.py`  
Builds daily video metrics and deltas.

11. `python src/build_fact_channel_daily.py`  
Builds daily channel metrics and deltas.

## Data Dependency Flow

1. `resolve_channels.py` -> `config/channels.yaml`
2. `config/channels.yaml` -> `discover_videos.py` + `snapshot_channels.py`
3. `discover_videos.py` -> `raw.channel_video_map`
4. `raw.channel_video_map` -> `snapshot_videos.py`
5. `snapshot_channels.py` -> `raw.channel_snapshot`
6. `snapshot_videos.py` -> `raw.video_snapshot`
7. `raw.*` + `init_analytics.py` -> `analytics.dim_*` + `analytics.fact_*`

## Notes

- API key required in `.env`:
  - `YOUTUBE_API_KEY=...`
- Snapshot scripts use retry/backoff for transient API failures.
- Snapshot strategy is daily overwrite for today (`DELETE ... WHERE snapshot_date = today` then insert).


## Airflow Orchestration (Meaningful Setup)

This repo now includes a Dockerized Airflow setup with separate DAGs for:
- `youtube_daily_pipeline`: daily snapshots + marts builds.
- `youtube_discovery_refresh`: latest-window discovery (default cap `MAX_VIDEOS_PER_CHANNEL=300`).
- `youtube_backfill_full_discovery`: manual full-history discovery (`MAX_VIDEOS_PER_CHANNEL=0`).

### Files Added
- `docker-compose.airflow.yml`
- `Dockerfile.airflow`
- `requirements-airflow.txt`
- `.env.airflow.example`
- `dags/youtube_daily_pipeline.py`
- `dags/youtube_discovery_refresh.py`
- `dags/youtube_backfill_full_discovery.py`

### Quick Start
1. Create Airflow env file:
   - copy `.env.airflow.example` to `.env.airflow`
   - set `YOUTUBE_API_KEY` and any overrides.
2. Start Airflow:
   - `docker compose -f docker-compose.airflow.yml up airflow-init`
   - `docker compose -f docker-compose.airflow.yml up -d`
3. Open UI:
   - `http://localhost:8080` (default: `admin` / `admin`)
4. Enable DAGs and trigger runs.

### Example `.env.airflow`
```env
# Copy to .env.airflow and fill values
AIRFLOW_UID=50000
AIRFLOW_PROJ_DIR=.

# Pipeline runtime vars
YOUTUBE_API_KEY=your_youtube_api_key_here
PIPELINE_DB_PATH=/opt/airflow/project/data/duckdb/youtube.duckdb
MAX_VIDEOS_PER_CHANNEL=300
VIDEO_SNAPSHOT_MIN_ROWS=100
YOUTUBE_API_POOL=duckdb_writer
```

### Recommended Operation
- Run `youtube_daily_pipeline` every day.
- Run `youtube_discovery_refresh` separately (daily or every few days) to keep API usage controlled.
- Run `youtube_backfill_full_discovery` only when you intentionally need full historical refresh.

### Data Quality Gates in Daily DAG
- Checks `raw.channel_snapshot` has rows for today.
- Checks `raw.video_snapshot` has at least `VIDEO_SNAPSHOT_MIN_ROWS` rows for today.
- Build tasks run only after checks pass.

### DuckDB Lock Caveat
DuckDB is single-writer oriented. Avoid editing the DB in external tools (for example, DBeaver write sessions) while Airflow tasks are running.
