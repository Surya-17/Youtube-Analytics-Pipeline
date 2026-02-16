#!/usr/bin/env python3
"""Build analytics.dim_video from latest raw.video_snapshot rows."""

from pathlib import Path
import os

import duckdb


DB_PATH = Path(os.getenv("PIPELINE_DB_PATH", str(Path(__file__).resolve().parents[1] / "data" / "duckdb" / "youtube.duckdb")))


def main() -> int:
    """Rebuild analytics.dim_video from the latest row per video_id in raw.video_snapshot."""
    # Stop early if database file is missing.
    if not DB_PATH.exists():
        print(f"DuckDB file not found at: {DB_PATH}")
        return 2

    # Open DuckDB connection.
    conn = duckdb.connect(str(DB_PATH))
    try:
        conn.execute("BEGIN TRANSACTION")
        try:
            # Rebuild strategy: truncate the target dimension table.
            conn.execute("ALTER TABLE analytics.dim_video ADD COLUMN IF NOT EXISTS duration_seconds INTEGER")
            conn.execute("ALTER TABLE analytics.dim_video ADD COLUMN IF NOT EXISTS is_short BOOLEAN")
            conn.execute("TRUNCATE TABLE analytics.dim_video")

            # Insert the latest snapshot row per video_id using window ranking.
            conn.execute(
                """
                INSERT OR REPLACE INTO analytics.dim_video (
                    video_id,
                    channel_id,
                    title,
                    published_at,
                    category_id,
                    duration_iso,
                    duration_seconds,
                    is_short,
                    privacy_status
                )
                WITH ranked AS (
                    SELECT
                        video_id,
                        channel_id,
                        title,
                        published_at,
                        category_id,
                        duration_iso,
                        privacy_status,
                        ROW_NUMBER() OVER (
                            PARTITION BY video_id
                            ORDER BY snapshot_ts DESC
                        ) AS rn
                    FROM raw.video_snapshot
                    WHERE video_id IS NOT NULL
                ),
                latest AS (
                    SELECT
                        video_id,
                        channel_id,
                        title,
                        published_at,
                        category_id,
                        duration_iso,
                        CASE
                            WHEN duration_iso IS NULL
                                OR trim(duration_iso) = ''
                                OR left(trim(duration_iso), 1) <> 'P' THEN NULL
                            ELSE (
                                COALESCE(CAST(NULLIF(regexp_extract(duration_iso, '([0-9]+)D', 1), '') AS INTEGER), 0) * 86400
                                + COALESCE(CAST(NULLIF(regexp_extract(duration_iso, '([0-9]+)H', 1), '') AS INTEGER), 0) * 3600
                                + COALESCE(CAST(NULLIF(regexp_extract(duration_iso, '([0-9]+)M', 1), '') AS INTEGER), 0) * 60
                                + COALESCE(CAST(NULLIF(regexp_extract(duration_iso, '([0-9]+)S', 1), '') AS INTEGER), 0)
                            )
                        END AS duration_seconds,
                        privacy_status
                    FROM ranked
                    WHERE rn = 1
                )
                SELECT
                    video_id,
                    channel_id,
                    title,
                    published_at,
                    category_id,
                    duration_iso,
                    duration_seconds,
                    CASE
                        WHEN duration_seconds IS NULL THEN NULL
                        WHEN duration_seconds <= 60 THEN TRUE
                        ELSE FALSE
                    END AS is_short,
                    privacy_status
                FROM (
                    SELECT
                        *,
                        ROW_NUMBER() OVER (
                            PARTITION BY video_id
                            ORDER BY published_at DESC NULLS LAST, channel_id, title
                        ) AS rn
                    FROM latest
                )
                WHERE rn = 1
                """
            )
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise

        # Print the final number of rows in dim_video.
        row_count = conn.execute("SELECT COUNT(*) FROM analytics.dim_video").fetchone()[0]
        print(f"Row count in analytics.dim_video: {row_count}")
    finally:
        # Always close DB connection.
        conn.close()

    # Return success exit code.
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
