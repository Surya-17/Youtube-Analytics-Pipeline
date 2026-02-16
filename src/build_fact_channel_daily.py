#!/usr/bin/env python3
"""Build analytics.fact_channel_daily from raw.channel_snapshot."""

from pathlib import Path
import os

import duckdb


DB_PATH = Path(os.getenv("PIPELINE_DB_PATH", str(Path(__file__).resolve().parents[1] / "data" / "duckdb" / "youtube.duckdb")))

CREATE_FACT_SQL = """
CREATE TABLE IF NOT EXISTS analytics.fact_channel_daily (
  snapshot_date DATE,
  channel_id VARCHAR,
  subscriber_count BIGINT,
  subscriber_delta BIGINT,
  view_count BIGINT,
  view_delta BIGINT,
  video_count BIGINT,
  video_count_delta BIGINT,
  PRIMARY KEY (snapshot_date, channel_id)
)
"""

REBUILD_FACT_SQL = """
DELETE FROM analytics.fact_channel_daily;

INSERT OR REPLACE INTO analytics.fact_channel_daily (
  snapshot_date,
  channel_id,
  subscriber_count,
  subscriber_delta,
  view_count,
  view_delta,
  video_count,
  video_count_delta
)
WITH dedup AS (
  SELECT
    snapshot_date,
    channel_id,
    subscriber_count,
    view_count,
    video_count,
    ROW_NUMBER() OVER (
      PARTITION BY snapshot_date, channel_id
      ORDER BY snapshot_ts DESC, channel_id
    ) AS rn
  FROM raw.channel_snapshot
  WHERE snapshot_date IS NOT NULL
    AND channel_id IS NOT NULL
),
base AS (
  SELECT
    snapshot_date,
    channel_id,
    TRY_CAST(subscriber_count AS BIGINT) AS subscriber_count,
    TRY_CAST(view_count AS BIGINT) AS view_count,
    TRY_CAST(video_count AS BIGINT) AS video_count
  FROM dedup
  WHERE rn = 1
),
final AS (
  SELECT
    snapshot_date,
    channel_id,
    subscriber_count,
    CASE
      WHEN subscriber_count IS NULL THEN NULL
      WHEN ROW_NUMBER() OVER (PARTITION BY channel_id ORDER BY snapshot_date) = 1 THEN 0
      WHEN LAG(subscriber_count) OVER (PARTITION BY channel_id ORDER BY snapshot_date) IS NULL THEN NULL
      ELSE subscriber_count - LAG(subscriber_count) OVER (PARTITION BY channel_id ORDER BY snapshot_date)
    END AS subscriber_delta,
    view_count,
    CASE
      WHEN view_count IS NULL THEN NULL
      WHEN ROW_NUMBER() OVER (PARTITION BY channel_id ORDER BY snapshot_date) = 1 THEN 0
      WHEN LAG(view_count) OVER (PARTITION BY channel_id ORDER BY snapshot_date) IS NULL THEN NULL
      ELSE view_count - LAG(view_count) OVER (PARTITION BY channel_id ORDER BY snapshot_date)
    END AS view_delta,
    video_count,
    CASE
      WHEN video_count IS NULL THEN NULL
      WHEN ROW_NUMBER() OVER (PARTITION BY channel_id ORDER BY snapshot_date) = 1 THEN 0
      WHEN LAG(video_count) OVER (PARTITION BY channel_id ORDER BY snapshot_date) IS NULL THEN NULL
      ELSE video_count - LAG(video_count) OVER (PARTITION BY channel_id ORDER BY snapshot_date)
    END AS video_count_delta
  FROM base
)
SELECT
  snapshot_date,
  channel_id,
  subscriber_count,
  subscriber_delta,
  view_count,
  view_delta,
  video_count,
  video_count_delta
FROM (
  SELECT
    *,
    ROW_NUMBER() OVER (
      PARTITION BY snapshot_date, channel_id
      ORDER BY snapshot_date, channel_id
    ) AS rn
  FROM final
)
WHERE rn = 1
ORDER BY snapshot_date, channel_id
"""


def main() -> int:
    """Rebuild analytics.fact_channel_daily and print row count plus latest-date top deltas."""
    # Stop if DuckDB file is not present yet.
    if not DB_PATH.exists():
        print(f"DuckDB file not found at: {DB_PATH}")
        return 2

    # Connect to DuckDB.
    conn = duckdb.connect(str(DB_PATH))
    try:
        # Use explicit transaction so table creation + rebuild happen atomically.
        conn.execute("BEGIN TRANSACTION")
        try:
            # Ensure fact table exists with expected schema.
            conn.execute(CREATE_FACT_SQL)
            # Fully rebuild fact data from raw.channel_snapshot.
            conn.execute(REBUILD_FACT_SQL)
            # Persist all changes.
            conn.execute("COMMIT")
        except Exception:
            # Revert all changes if any SQL statement fails.
            conn.execute("ROLLBACK")
            raise

        # Print total row count in rebuilt fact table.
        row_count = conn.execute("SELECT COUNT(*) FROM analytics.fact_channel_daily").fetchone()[0]
        # Find latest snapshot_date currently available.
        latest_snapshot_date = conn.execute(
            "SELECT MAX(snapshot_date) FROM analytics.fact_channel_daily"
        ).fetchone()[0]
        print(f"Row count in analytics.fact_channel_daily: {row_count}")
        print(f"Latest snapshot_date: {latest_snapshot_date}")

        # Check whether dim_channel exists so we can show channel titles in output.
        has_dim_channel = conn.execute(
            """
            SELECT COUNT(*) > 0
            FROM information_schema.tables
            WHERE table_schema = 'analytics'
              AND table_name = 'dim_channel'
            """
        ).fetchone()[0]

        # If no facts exist yet, there is no top-10 report to show.
        if latest_snapshot_date is None:
            print("No rows available for top-10 output.")
            return 0

        # Preferred output: include channel title via dim_channel.
        if has_dim_channel:
            top_rows = conn.execute(
                """
                SELECT
                  f.snapshot_date,
                  f.channel_id,
                  COALESCE(d.title, f.channel_id) AS channel_label,
                  f.subscriber_delta
                FROM analytics.fact_channel_daily f
                LEFT JOIN analytics.dim_channel d
                  ON d.channel_id = f.channel_id
                WHERE f.snapshot_date = ?
                ORDER BY f.subscriber_delta DESC NULLS LAST, f.channel_id
                LIMIT 10
                """,
                [latest_snapshot_date],
            ).fetchall()
            print("Top 10 channels by subscriber_delta on latest snapshot_date:")
            # Print each ranked row.
            for idx, row in enumerate(top_rows, start=1):
                snapshot_date, channel_id, channel_label, subscriber_delta = row
                print(
                    f"{idx:>2}. snapshot_date={snapshot_date}, channel_id={channel_id}, "
                    f"title={channel_label}, subscriber_delta={subscriber_delta}"
                )
        else:
            # Fallback output when dim_channel is not present.
            top_rows = conn.execute(
                """
                SELECT
                  snapshot_date,
                  channel_id,
                  subscriber_delta
                FROM analytics.fact_channel_daily
                WHERE snapshot_date = ?
                ORDER BY subscriber_delta DESC NULLS LAST, channel_id
                LIMIT 10
                """,
                [latest_snapshot_date],
            ).fetchall()
            print("Top 10 channels by subscriber_delta on latest snapshot_date:")
            # Print each ranked row using channel_id only.
            for idx, row in enumerate(top_rows, start=1):
                snapshot_date, channel_id, subscriber_delta = row
                print(
                    f"{idx:>2}. snapshot_date={snapshot_date}, channel_id={channel_id}, "
                    f"subscriber_delta={subscriber_delta}"
                )
    finally:
        # Always release DB connection.
        conn.close()

    # Return success exit code.
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
