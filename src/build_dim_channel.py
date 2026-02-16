#!/usr/bin/env python3
"""Build analytics.dim_channel from latest raw.channel_snapshot rows."""

from pathlib import Path
import os

import duckdb


DB_PATH = Path(os.getenv("PIPELINE_DB_PATH", str(Path(__file__).resolve().parents[1] / "data" / "duckdb" / "youtube.duckdb")))


def main() -> int:
    """Upsert latest per-channel attributes into analytics.dim_channel and print row count."""
    # Stop early if the expected DuckDB file does not exist.
    if not DB_PATH.exists():
        print(f"DuckDB file not found at: {DB_PATH}")
        return 2

    # Open a connection to run SQL statements.
    conn = duckdb.connect(str(DB_PATH))
    try:
        # Insert the latest channel attributes per channel_id into the SCD1 dimension.
        # ROW_NUMBER(...) picks the most recent snapshot_ts row for each channel.
        conn.execute(
            """
            INSERT OR REPLACE INTO analytics.dim_channel (channel_id, title, country, published_at)
            WITH ranked AS (
                SELECT
                    channel_id,
                    title,
                    country,
                    published_at,
                    ROW_NUMBER() OVER (
                        PARTITION BY channel_id
                        ORDER BY snapshot_ts DESC
                    ) AS rn
                FROM raw.channel_snapshot
                WHERE channel_id IS NOT NULL
            )
            SELECT channel_id, title, country, published_at
            FROM ranked
            WHERE rn = 1
            """
        )

        # Report total rows currently present in the dimension table.
        row_count = conn.execute("SELECT COUNT(*) FROM analytics.dim_channel").fetchone()[0]
        print(f"Row count in analytics.dim_channel: {row_count}")
    finally:
        # Always close the connection.
        conn.close()

    # Return success exit code.
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
