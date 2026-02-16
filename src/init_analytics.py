#!/usr/bin/env python3
"""Initialize analytics schema/tables in DuckDB using SQL DDL file."""

from pathlib import Path
import os

import duckdb


DB_PATH = Path(os.getenv("PIPELINE_DB_PATH", str(Path(__file__).resolve().parents[1] / "data" / "duckdb" / "youtube.duckdb")))
DDL_PATH = Path(__file__).resolve().parents[1] / "sql" / "ddl_analytics_duckdb.sql"


def main() -> int:
    """Execute analytics DDL SQL against youtube.duckdb."""
    # Validate database path first.
    if not DB_PATH.exists():
        print(f"DuckDB file not found at: {DB_PATH}")
        return 2

    # Validate DDL file path.
    if not DDL_PATH.exists():
        print(f"DDL file not found at: {DDL_PATH}")
        return 2

    # Load full DDL SQL script text.
    ddl_sql = DDL_PATH.read_text(encoding="utf-8")

    # Execute DDL against DuckDB.
    conn = duckdb.connect(str(DB_PATH))
    try:
        conn.execute(ddl_sql)
    finally:
        # Always close DB connection.
        conn.close()

    # Print success and return 0.
    print(f"Analytics schema initialized successfully from: {DDL_PATH}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
