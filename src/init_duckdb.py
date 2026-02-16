#!/usr/bin/env python3
# Purpose: Initialize the project's DuckDB file and create the `raw` schema
# and tables used by the youtube-pipeline for storing snapshots and mappings.
"""Initialize DuckDB with raw schema tables for the youtube-pipeline project.

This script creates the file `data/duckdb/youtube.duckdb` (if needed)
and runs the provided DDL to create the `raw` schema and tables.
"""

from pathlib import Path
import sys

try:
    import duckdb
except Exception as e:
    print("Missing dependency: duckdb is required. Install with: pip install duckdb")
    raise


DB_PATH = Path(os.getenv("PIPELINE_DB_PATH", str(Path(__file__).resolve().parents[1] / "data" / "duckdb" / "youtube.duckdb")))


DDL = '''
CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.channel_snapshot (
  snapshot_ts TIMESTAMP,
  snapshot_date DATE,
  channel_id  VARCHAR,
  title       VARCHAR,
  published_at TIMESTAMP,
  country     VARCHAR,
  subscriber_count BIGINT,
  view_count  BIGINT,
  video_count BIGINT,
  uploads_playlist_id VARCHAR,
  raw_json    JSON
);

CREATE TABLE IF NOT EXISTS raw.channel_video_map (
  channel_id    VARCHAR,
  video_id      VARCHAR,
  first_seen_at TIMESTAMP,
  PRIMARY KEY (channel_id, video_id)
);

CREATE TABLE IF NOT EXISTS raw.video_snapshot (
  snapshot_ts TIMESTAMP,
  snapshot_date DATE,
  video_id    VARCHAR,
  channel_id  VARCHAR,
  title       VARCHAR,
  published_at TIMESTAMP,
  duration_iso VARCHAR,
  category_id VARCHAR,
  privacy_status VARCHAR,
  view_count  BIGINT,
  like_count  BIGINT,
  comment_count BIGINT,
  raw_json    JSON
);
'''


def ensure_parent_dir(path: Path) -> None:
    """Create parent directory for the DuckDB file when missing."""
    # Create parent folders recursively; no error if already present.
    path.parent.mkdir(parents=True, exist_ok=True)


def create_db_and_tables(db_path: Path) -> None:
    """Create/connect database file and execute raw-schema DDL statements."""
    # Ensure destination directory exists before opening DB file.
    ensure_parent_dir(db_path)
    # Open (or create) DuckDB file.
    conn = duckdb.connect(str(db_path))
    try:
        # Execute statements individually to avoid issues with multi-statement execution
        for stmt in DDL.split(';'):
            # Remove surrounding whitespace from each split statement.
            s = stmt.strip()
            # Skip empty fragments from split().
            if not s:
                continue
            # Execute one DDL statement.
            conn.execute(s)
        # Print success path for confirmation.
        print(f"DuckDB initialized at: {db_path}")
    finally:
        # Always close connection.
        conn.close()


def main() -> int:
    """Initialize raw schema/tables and return process exit code."""
    try:
        # Build raw schema and tables.
        create_db_and_tables(DB_PATH)
    except Exception as exc:
        # Print failure details and return non-zero exit code.
        print(f"Failed to initialize DuckDB: {exc}")
        return 2
    # Return success code.
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
