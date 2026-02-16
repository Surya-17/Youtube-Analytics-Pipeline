"""
snapshot_channels.py
Purpose: Fetch channel metadata for channels listed in config/channels.yaml and
write a daily snapshot into raw.channel_snapshot using delete+reinsert for
today's snapshot_date.
"""

from pathlib import Path
import os
from typing import Any, Dict, List, Tuple
import json
from datetime import datetime, timezone
import time
import random

from dotenv import load_dotenv
import duckdb
import requests
import yaml

load_dotenv()
API_KEY = os.getenv("YOUTUBE_API_KEY")
if not API_KEY:
    raise SystemExit("Missing YOUTUBE_API_KEY in .env")

DB_PATH = Path(os.getenv("PIPELINE_DB_PATH", str(Path(__file__).resolve().parents[1] / "data" / "duckdb" / "youtube.duckdb")))
CFG_PATH = Path(__file__).resolve().parents[1] / "config" / "channels.yaml"
BASE_URL = "https://www.googleapis.com/youtube/v3/channels"


def connect_db(db_path: Path):
    """Connect to DuckDB at db_path and return the connection."""
    # Open a DuckDB connection to the target file.
    return duckdb.connect(str(db_path))


def load_channels(cfg_path: Path) -> List[Dict[str, Any]]:
    """Load channels list from config/channels.yaml."""
    # Read YAML config content as text.
    raw_text = cfg_path.read_text(encoding="utf-8")
    try:
        # Parse YAML normally.
        cfg = yaml.safe_load(raw_text)
    except yaml.YAMLError:
        # Tolerate accidental leading "- # ..." comment lines.
        cleaned = "\n".join(
            line[2:] if line.startswith("- #") else line for line in raw_text.splitlines()
        )
        # Retry parse after cleanup fallback.
        cfg = yaml.safe_load(cleaned)

    # Read top-level channels list if structure is dict-like.
    if isinstance(cfg, dict):
        channels = cfg.get("channels", [])
    else:
        channels = []

    # Keep only dictionary entries to avoid malformed rows.
    return [c for c in channels if isinstance(c, dict)]


def fetch_channel(
    api_key: str,
    channel_id: str = "",
    handle: str = "",
    max_retries: int = 5,
) -> Tuple[dict, int]:
    """Call YouTube channels API for one channel id or handle with retry/backoff."""
    # Ensure at least one identifier is provided.
    if not channel_id and not handle:
        raise ValueError("Either channel_id or handle is required")

    # Build common channels.list params.
    params = {
        "part": "snippet,statistics,contentDetails",
        "key": api_key,
    }
    # Prefer direct channel_id when present; else resolve by handle.
    if channel_id:
        params["id"] = channel_id
    else:
        params["forHandle"] = handle

    # Retry on rate-limit and transient server errors.
    retry_codes = {429, 500, 502, 503, 504}
    attempt = 0

    # Request loop with bounded retries and exponential backoff.
    while attempt < max_retries:
        attempt += 1
        try:
            # Execute API call.
            r = requests.get(BASE_URL, params=params, timeout=30)
        except requests.RequestException:
            # Retry network exceptions unless max retries reached.
            if attempt >= max_retries:
                raise
            time.sleep((2 ** (attempt - 1)) + random.random())
            continue

        # Retry selected HTTP status codes with backoff.
        if r.status_code in retry_codes:
            if attempt >= max_retries:
                r.raise_for_status()
            time.sleep((2 ** (attempt - 1)) + random.random())
            continue

        # For success and non-retry statuses, raise if needed then return JSON.
        r.raise_for_status()
        return r.json(), attempt

    # Defensive fallback if loop exits unexpectedly.
    raise RuntimeError("Failed to fetch channel after retries")


def parse_channel_items(items: List[Dict[str, Any]], snapshot_ts, snapshot_date) -> List[Tuple]:
    """Parse YouTube channels API items into rows matching raw.channel_snapshot."""
    rows: List[Tuple] = []

    def _to_int(val):
        # Convert counts to int; map invalid/missing values to None.
        try:
            if val is None:
                return None
            return int(val)
        except Exception:
            return None

    # Transform each API item into one raw.channel_snapshot row tuple.
    for item in items:
        snippet = item.get("snippet", {})
        stats = item.get("statistics", {})
        content = item.get("contentDetails", {})
        playlists = content.get("relatedPlaylists", {})

        # Parse RFC3339 timestamp (Z suffix) into Python datetime.
        published_at = snippet.get("publishedAt")
        if published_at:
            published_at = datetime.fromisoformat(published_at.replace("Z", "+00:00"))

        # Build row tuple in target insert-column order.
        row = (
            snapshot_ts,
            snapshot_date,
            item.get("id"),
            snippet.get("title"),
            published_at,
            snippet.get("country"),
            _to_int(stats.get("subscriberCount")),
            _to_int(stats.get("viewCount")),
            _to_int(stats.get("videoCount")),
            playlists.get("uploads"),
            json.dumps(item, ensure_ascii=False),
        )
        rows.append(row)

    # Return all parsed rows for bulk insert.
    return rows


def delete_snapshot_date(conn, snapshot_date) -> None:
    """Delete rows from raw.channel_snapshot for the given snapshot_date."""
    # Daily overwrite strategy: clear existing rows for this date.
    conn.execute("DELETE FROM raw.channel_snapshot WHERE snapshot_date = ?", [snapshot_date])


def insert_channel_snapshots(conn, rows: List[Tuple]) -> int:
    """Bulk insert rows into raw.channel_snapshot. Returns number of rows inserted."""
    # Fast-exit when nothing to insert.
    if not rows:
        return 0

    # Insert SQL for bulk executemany.
    insert_sql = (
        "INSERT INTO raw.channel_snapshot ("
        "snapshot_ts, snapshot_date, channel_id, title, published_at, country, "
        "subscriber_count, view_count, video_count, uploads_playlist_id, raw_json"
        ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
    )
    # Bulk write all parsed rows.
    conn.executemany(insert_sql, rows)
    # Return number of rows inserted.
    return len(rows)


def main() -> int:
    """Fetch current metadata for configured channels and store daily raw snapshot rows."""
    # Validate required files.
    if not DB_PATH.exists():
        print(f"DuckDB file not found at: {DB_PATH}")
        return 2
    if not CFG_PATH.exists():
        print(f"Channels config not found at: {CFG_PATH}")
        return 2

    # Load configured channels from YAML.
    channels = load_channels(CFG_PATH)
    print(f"Loaded {len(channels)} channel config entrie(s)")
    if not channels:
        print("No channels found in config/channels.yaml")
        return 0

    # Use one run timestamp/date for all rows in this snapshot.
    snapshot_ts = datetime.now(timezone.utc)
    snapshot_date = snapshot_ts.date()

    # Counters and row buffer for final bulk insert.
    total_request_attempts = 0
    rows_to_insert: List[Tuple] = []

    # Fetch channel metadata one-by-one.
    for idx, ch in enumerate(channels, start=1):
        channel_id = str(ch.get("channel_id") or "").strip()
        handle = str(ch.get("handle") or "").strip()

        # Skip invalid config entries with no identifier.
        if not channel_id and not handle:
            print(f"Channel {idx}/{len(channels)} skipped: missing channel_id and handle")
            continue

        # Call API with retry and track attempts.
        data, attempts = fetch_channel(API_KEY, channel_id=channel_id, handle=handle, max_retries=5)
        total_request_attempts += attempts

        # Parse response items and append to insert buffer.
        items = data.get("items", [])
        print(f"Channel {idx}/{len(channels)}: API returned {len(items)} item(s)")
        if not items:
            continue

        rows_to_insert.extend(parse_channel_items(items, snapshot_ts, snapshot_date))

    # Write all data in one explicit transaction.
    conn = connect_db(DB_PATH)
    try:
        conn.execute("BEGIN TRANSACTION")
        try:
            # Option 1 strategy: delete today's rows then reinsert.
            delete_snapshot_date(conn, snapshot_date)
            inserted = insert_channel_snapshots(conn, rows_to_insert)
            conn.execute("COMMIT")
        except Exception:
            # Roll back partial writes on any failure.
            conn.execute("ROLLBACK")
            raise

        # Verify resulting row count for today's date.
        cnt = conn.execute(
            "SELECT COUNT(*) FROM raw.channel_snapshot WHERE snapshot_date = ?", [snapshot_date]
        ).fetchone()[0]
        print(
            f"Final: request_attempts={total_request_attempts}, rows_prepared={len(rows_to_insert)}, rows_inserted={inserted}"
        )
        print(f"Total rows in raw.channel_snapshot for {snapshot_date}: {cnt}")
    finally:
        # Always close DB connection.
        conn.close()

    # Return success exit code.
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
