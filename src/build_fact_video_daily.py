#!/usr/bin/env python3
"""Build analytics.fact_video_daily from raw.video_snapshot."""

from pathlib import Path
import os

import duckdb


DB_PATH = Path(os.getenv("PIPELINE_DB_PATH", str(Path(__file__).resolve().parents[1] / "data" / "duckdb" / "youtube.duckdb")))


def main() -> int:
    """Rebuild analytics.fact_video_daily from raw.video_snapshot and print summary outputs."""
    # Stop early if DuckDB database file is missing.
    if not DB_PATH.exists():
        print(f"DuckDB file not found at: {DB_PATH}")
        return 2

    # Open database connection.
    conn = duckdb.connect(str(DB_PATH))
    try:
        # Rebuild strategy: clear fact table before inserting recomputed rows.
        conn.execute("TRUNCATE TABLE analytics.fact_video_daily")

        # Insert rebuilt rows using dedupe + window delta SQL logic.
        conn.execute(
            """
            INSERT INTO analytics.fact_video_daily (
                snapshot_date,
                video_id,
                channel_id,
                views,
                likes,
                comments,
                views_delta,
                likes_delta,
                comments_delta
            )
            WITH deduped AS (
                SELECT
                    snapshot_date,
                    video_id,
                    channel_id,
                    view_count AS views,
                    like_count AS likes,
                    comment_count AS comments,
                    ROW_NUMBER() OVER (
                        PARTITION BY snapshot_date, video_id
                        ORDER BY snapshot_ts DESC
                    ) AS rn
                FROM raw.video_snapshot
                WHERE snapshot_date IS NOT NULL
                  AND video_id IS NOT NULL
            ),
            base AS (
                SELECT
                    snapshot_date,
                    video_id,
                    channel_id,
                    views,
                    likes,
                    comments
                FROM deduped
                WHERE rn = 1
            ),
            with_deltas AS (
                SELECT
                    snapshot_date,
                    video_id,
                    channel_id,
                    views,
                    likes,
                    comments,
                    views - LAG(views) OVER (
                        PARTITION BY video_id
                        ORDER BY snapshot_date
                    ) AS views_delta,
                    likes - LAG(likes) OVER (
                        PARTITION BY video_id
                        ORDER BY snapshot_date
                    ) AS likes_delta,
                    comments - LAG(comments) OVER (
                        PARTITION BY video_id
                        ORDER BY snapshot_date
                    ) AS comments_delta
                FROM base
            )
            SELECT
                snapshot_date,
                video_id,
                channel_id,
                views,
                likes,
                comments,
                COALESCE(views_delta, 0) AS views_delta,
                COALESCE(likes_delta, 0) AS likes_delta,
                COALESCE(comments_delta, 0) AS comments_delta
            FROM with_deltas
            """
        )

        # Print total rows currently in fact table.
        row_count = conn.execute("SELECT COUNT(*) FROM analytics.fact_video_daily").fetchone()[0]
        print(f"Row count in analytics.fact_video_daily: {row_count}")

        # Identify latest available snapshot date for sample output.
        latest_snapshot_date = conn.execute(
            "SELECT MAX(snapshot_date) FROM analytics.fact_video_daily"
        ).fetchone()[0]

        # Keep sample query text visible for quick reuse in ad-hoc analysis.
        sample_sql = """
SELECT snapshot_date, video_id, channel_id, views_delta
FROM analytics.fact_video_daily
WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM analytics.fact_video_daily)
ORDER BY views_delta DESC, video_id
LIMIT 10
"""
        print("Sample query (top 10 videos by views_delta for latest snapshot_date):")
        print(sample_sql.strip())

        # If fact table is empty, stop after summary prints.
        if latest_snapshot_date is None:
            print("No rows available for sample output.")
            return 0

        # Execute sample top-10 query and print rows.
        sample_rows = conn.execute(sample_sql).fetchall()
        print(f"Latest snapshot_date: {latest_snapshot_date}")
        for i, row in enumerate(sample_rows, start=1):
            snapshot_date, video_id, channel_id, views_delta = row
            print(
                f"{i:>2}. snapshot_date={snapshot_date}, video_id={video_id}, "
                f"channel_id={channel_id}, views_delta={views_delta}"
            )
    finally:
        # Always close connection.
        conn.close()

    # Return success exit code.
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
