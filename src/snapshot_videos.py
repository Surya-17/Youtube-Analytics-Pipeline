"""
snapshot_videos.py
Purpose: Query DuckDB for distinct video IDs discovered in
`raw.channel_video_map` and print the total count. Loads the
`YOUTUBE_API_KEY` from `.env` to ensure environment configuration is present
(for future API calls), but does not perform any network requests.
"""

from pathlib import Path
import os
from typing import List, Dict, Any, Tuple
import json
from datetime import datetime, timezone
import time
import random

from dotenv import load_dotenv
import duckdb
import requests

load_dotenv()
API_KEY = os.getenv("YOUTUBE_API_KEY")
if not API_KEY:
    raise SystemExit("Missing YOUTUBE_API_KEY in .env")

DB_PATH = Path(os.getenv("PIPELINE_DB_PATH", str(Path(__file__).resolve().parents[1] / "data" / "duckdb" / "youtube.duckdb")))


def get_api_key() -> str:
    """Return the loaded YOUTUBE_API_KEY (ensures it's present)."""
    # Centralized accessor keeps key validation in one place.
    return API_KEY


def connect_db(db_path: Path):
    """Connect to DuckDB at `db_path` and return the connection."""
    # Open DuckDB connection to local file.
    return duckdb.connect(str(db_path))


def fetch_distinct_video_ids(conn) -> List[str]:
    """Query `raw.channel_video_map` for distinct `video_id` values."""
    # Read unique video IDs discovered from uploads playlists.
    rows = conn.execute("SELECT DISTINCT video_id FROM raw.channel_video_map").fetchall()
    # Filter null/empty tuples and return plain list of IDs.
    return [r[0] for r in rows if r and r[0] is not None]


def fetch_videos_batch(api_key: str, video_ids: List[str], max_retries: int = 5) -> Tuple[dict, int]:
    """Call YouTube `videos` API for up to 50 video IDs with retry/backoff.

    Returns a tuple of (parsed_json, attempts_made).
    Retries on HTTP status codes 429, 500, 502, 503, 504 with exponential backoff.
    """
    # Endpoint and params for videos.list request (max 50 IDs per call).
    url = "https://www.googleapis.com/youtube/v3/videos"
    params = {
        "part": "snippet,contentDetails,statistics,status",
        "id": ",".join(video_ids[:50]),
        "key": api_key,
    }

    retry_codes = {429, 500, 502, 503, 504}

    attempt = 0
    # Retry loop with exponential backoff for transient failures.
    while attempt < max_retries:
        attempt += 1
        try:
            # Execute HTTP request for this batch.
            r = requests.get(url, params=params, timeout=30)
        except requests.RequestException as exc:
            # network-level error, decide whether to retry
            if attempt >= max_retries:
                raise
            sleep_for = (2 ** (attempt - 1)) + random.random()
            time.sleep(sleep_for)
            continue

        # If we got a response, check status
        if r.status_code in retry_codes:
            if attempt >= max_retries:
                r.raise_for_status()
            sleep_for = (2 ** (attempt - 1)) + random.random()
            time.sleep(sleep_for)
            continue

        # For other statuses, raise for status (will raise on 4xx/5xx not in retry_codes)
        r.raise_for_status()
        # Return parsed payload and number of attempts used.
        return r.json(), attempt

    # If we exit loop without returning, raise a generic error
    raise RuntimeError("Failed to fetch videos after retries")


def parse_video_items(items: List[Dict[str, Any]], snapshot_ts, snapshot_date) -> List[Tuple]:
    """Parse YouTube `videos` API items into rows matching raw.video_snapshot.

    Returns a list of tuples in the order:
    (snapshot_ts, snapshot_date, video_id, channel_id, title, published_at,
     duration_iso, category_id, privacy_status, view_count, like_count,
     comment_count, raw_json)

    Counts are cast to int when present; missing values become None. The
    `raw_json` field contains the full item JSON as a string.
    """
    rows: List[Tuple] = []

    def _to_int(val):
        # Convert numeric strings to int; missing/invalid values become None.
        try:
            if val is None:
                return None
            return int(val)
        except Exception:
            return None

    for item in items:
        # Extract core video/snippet fields.
        video_id = item.get("id")
        snippet = item.get("snippet", {})
        channel_id = snippet.get("channelId")
        title = snippet.get("title")
        published_at = snippet.get("publishedAt")
        # Parse published timestamp to timezone-aware datetime when valid.
        if published_at:
            try:
                published_at = datetime.fromisoformat(published_at.replace("Z", "+00:00"))
            except ValueError:
                published_at = None

        # Extract video content metadata.
        content = item.get("contentDetails", {})
        duration_iso = content.get("duration")

        category_id = snippet.get("categoryId")

        # Extract privacy status.
        status = item.get("status", {})
        privacy_status = status.get("privacyStatus")

        # Extract engagement counters.
        statistics = item.get("statistics", {})
        view_count = _to_int(statistics.get("viewCount"))
        like_count = _to_int(statistics.get("likeCount"))
        comment_count = _to_int(statistics.get("commentCount"))

        # Keep raw API object JSON for auditing/reprocessing.
        raw_json = json.dumps(item, ensure_ascii=False)

        # Append row in insert-column order.
        rows.append((
            snapshot_ts,
            snapshot_date,
            video_id,
            channel_id,
            title,
            published_at,
            duration_iso,
            category_id,
            privacy_status,
            view_count,
            like_count,
            comment_count,
            raw_json,
        ))

    # Return parsed row list for bulk insert.
    return rows


def delete_snapshot_date(conn, snapshot_date) -> None:
    """Delete any rows in `raw.video_snapshot` for `snapshot_date` (simple dedupe)."""
    # Option 1 daily overwrite strategy.
    conn.execute("DELETE FROM raw.video_snapshot WHERE snapshot_date = ?", [snapshot_date])


def insert_video_snapshots(conn, rows: List[Tuple]) -> int:
    """Bulk insert rows into `raw.video_snapshot`. Returns number of rows inserted."""
    # No-op when there are no rows to insert.
    if not rows:
        return 0
    # Parameterized insert SQL matching table column order.
    insert_sql = (
        "INSERT INTO raw.video_snapshot ("
        "snapshot_ts, snapshot_date, video_id, channel_id, title, published_at, "
        "duration_iso, category_id, privacy_status, view_count, like_count, comment_count, raw_json)"
        " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
    )
    # Bulk insert all rows.
    conn.executemany(insert_sql, rows)
    # Return inserted count.
    return len(rows)


def main() -> int:
    """Fetch current metadata for discovered videos and store daily raw snapshot rows."""
    # Ensure API key is loaded (no network calls in this script yet)
    _ = get_api_key()

    # Validate DB file path.
    db_path = DB_PATH
    if not db_path.exists():
        print(f"DuckDB file not found at: {db_path}")
        return 2

    # Open DB connection and read discovered video IDs.
    conn = connect_db(db_path)
    try:
        video_ids = fetch_distinct_video_ids(conn)
        print(f"Found {len(video_ids)} distinct video_id(s) in raw.channel_video_map")
        if not video_ids:
            print("No video IDs available to fetch metadata.")
            return 0

        # Prepare snapshot metadata (same for entire run)
        snapshot_ts = datetime.now(timezone.utc)
        snapshot_date = snapshot_ts.date()

        # Counters
        total_request_attempts = 0
        successful_batches = 0
        total_items_returned = 0
        total_inserted_rows = 0

        # Use explicit transaction so delete+all inserts are atomic.
        conn.execute("BEGIN TRANSACTION")
        try:
            # Delete any existing rows for today's snapshot date (dedupe strategy)
            delete_snapshot_date(conn, snapshot_date)

            # Process IDs in batches of 50
            batch_size = 50
            batches = [video_ids[i : i + batch_size] for i in range(0, len(video_ids), batch_size)]
            total_batches = len(batches)

            # Fetch API data batch-by-batch and insert parsed rows.
            for idx, batch_ids in enumerate(batches):
                data, attempts = fetch_videos_batch(API_KEY, batch_ids, max_retries=5)
                total_request_attempts += attempts
                successful_batches += 1

                items = data.get("items", [])
                total_items_returned += len(items)

                print(f"Batch {idx+1}/{total_batches}: API returned {len(items)} item(s)")

                if items:
                    rows = parse_video_items(items, snapshot_ts, snapshot_date)
                    inserted = insert_video_snapshots(conn, rows)
                    total_inserted_rows += inserted

                # Print progress every 5 batches
                if (idx + 1) % 5 == 0 or (idx + 1) == total_batches:
                    print(
                        f"Progress: processed {idx+1}/{total_batches} batches; "
                        f"request_attempts={total_request_attempts}, successful_batches={successful_batches}, items_returned={total_items_returned}, "
                        f"rows_inserted={total_inserted_rows}"
                    )

            # Persist all transactional writes.
            conn.execute("COMMIT")
        except Exception:
            # Roll back all writes on any failure.
            conn.execute("ROLLBACK")
            raise

        # Final confirm count in DB for today
        cnt = conn.execute(
            "SELECT COUNT(*) FROM raw.video_snapshot WHERE snapshot_date = ?", [snapshot_date]
        ).fetchone()[0]
        print(f"Final: total request attempts={total_request_attempts}, successful_batches={successful_batches}, total items returned={total_items_returned}, total rows inserted={total_inserted_rows}")
        print(f"Total rows in raw.video_snapshot for {snapshot_date}: {cnt}")
    finally:
        # Always close DB connection.
        conn.close()

    # Return success exit code.
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
