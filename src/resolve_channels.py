"""
resolve_channels.py
Purpose: Resolve a list of YouTube handles into channel metadata (channel_id,
uploads playlist id, title) and write the result to `config/channels.yaml`. This
is a helper script to bootstrap the pipeline's channel configuration.
"""

import os
import yaml
import requests
from dotenv import load_dotenv

load_dotenv()
API_KEY = os.getenv("YOUTUBE_API_KEY")
if not API_KEY:
    raise SystemExit("Missing YOUTUBE_API_KEY in .env")

BASE = "https://www.googleapis.com/youtube/v3/channels"

HANDLES = [
    "@UnitedGamer",
    "@ValorantCurios",
    "@MrBeast",
    "@Netflix",
    "@GothamChess",
    "@Formula1"
]

def channels_list_for_handle(handle: str) -> dict:
    """Resolve one YouTube handle via channels.list and return full API payload."""
    # Build channels.list request params.
    params = {
        "part": "snippet,statistics,contentDetails",
        "forHandle": handle,   # keep the @
        "key": API_KEY,
    }
    # Execute API request and raise on HTTP errors.
    r = requests.get(BASE, params=params, timeout=30)
    r.raise_for_status()
    # Return parsed JSON response body.
    return r.json()

# Collect resolved channel objects for YAML output.
out = {"channels": []}

# Resolve each handle and append mapped channel metadata.
for h in HANDLES:
    data = channels_list_for_handle(h)
    items = data.get("items", [])
    if not items:
        print(f"[WARN] No channel found for handle: {h}")
        continue

    ch = items[0]
    channel_id = ch["id"]
    uploads_playlist_id = ch["contentDetails"]["relatedPlaylists"]["uploads"]
    title = ch["snippet"].get("title")

    # Keep only fields needed by downstream scripts.
    out["channels"].append({
        "handle": h,
        "title": title,
        "channel_id": channel_id,
        "uploads_playlist_id": uploads_playlist_id,
    })

# Ensure config directory exists and write YAML config file.
os.makedirs("config", exist_ok=True)
with open("config/channels.yaml", "w") as f:
    yaml.safe_dump(out, f, sort_keys=False)

# Print summary of resolved channels.
print("Wrote config/channels.yaml with", len(out["channels"]), "channels")
