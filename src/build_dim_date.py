#!/usr/bin/env python3
"""Rebuild analytics.dim_date from raw snapshot date ranges."""

from datetime import timedelta
from pathlib import Path
import os

import duckdb


DB_PATH = Path(os.getenv("PIPELINE_DB_PATH", str(Path(__file__).resolve().parents[1] / "data" / "duckdb" / "youtube.duckdb")))


def main() -> int:
    """Rebuild analytics.dim_date from the min/max snapshot dates in raw snapshot tables."""
    # Stop early if the DuckDB file has not been initialized yet.
    if not DB_PATH.exists():
        print(f"DuckDB file not found at: {DB_PATH}")
        return 2

    # Open database connection for read/write operations.
    conn = duckdb.connect(str(DB_PATH))
    try:
        # Read the overall min/max dates across both raw snapshot tables.
        min_max = conn.execute(
            """
            WITH all_dates AS (
                SELECT snapshot_date FROM raw.video_snapshot
                UNION ALL
                SELECT snapshot_date FROM raw.channel_snapshot
            )
            SELECT MIN(snapshot_date), MAX(snapshot_date)
            FROM all_dates
            """
        ).fetchone()

        # Unpack query result tuple.
        min_date, max_date = min_max[0], min_max[1]

        # Rebuild strategy: clear the date dimension before fresh insert.
        conn.execute("TRUNCATE TABLE analytics.dim_date")

        # If no snapshot dates exist yet, there is nothing to build.
        if min_date is None or max_date is None:
            print("Inserted 0 rows into analytics.dim_date")
            return 0

        # Build one row per calendar day in the inclusive [min_date, max_date] range.
        rows = []
        current = min_date
        while current <= max_date:
            # Use ISO week number for weekly analytics.
            iso_week = current.isocalendar().week
            # date_key format is YYYYMMDD as integer.
            date_key = int(current.strftime("%Y%m%d"))
            # Append one dimension row tuple.
            rows.append(
                (
                    date_key,
                    current,
                    current.year,
                    current.month,
                    current.day,
                    iso_week,
                )
            )
            # Move to next day.
            current += timedelta(days=1)

        # Bulk insert all generated date rows.
        conn.executemany(
            """
            INSERT INTO analytics.dim_date (date_key, date, year, month, day, week)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            rows,
        )

        # Print load summary.
        print(f"Inserted {len(rows)} rows into analytics.dim_date")
    finally:
        # Ensure connection is closed even if SQL fails.
        conn.close()

    # Return success exit code.
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
