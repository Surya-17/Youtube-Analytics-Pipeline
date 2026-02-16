#!/usr/bin/env python3
"""
Run the YouTube warehouse daily pipeline end-to-end (no Airflow).

Typical usage:
  python -m src.run_daily_pipeline

Common options:
  python -m src.run_daily_pipeline --skip-discovery
  python -m src.run_daily_pipeline --only snapshots
  python -m src.run_daily_pipeline --only builds
  python -m src.run_daily_pipeline --fail-fast false
"""

from __future__ import annotations

import argparse
import subprocess
import sys
import time
from dataclasses import dataclass
from typing import List, Optional


@dataclass(frozen=True)
class Step:
    name: str
    module: str  # run via: python -m <module>


def run_step(step: Step, fail_fast: bool = True) -> bool:
    print(f"\n=== {step.name} ===")
    print(f"-> python -m {step.module}")
    start = time.time()

    proc = subprocess.run([sys.executable, "-m", step.module], check=False)
    elapsed = time.time() - start

    if proc.returncode == 0:
        print(f"✅ OK ({elapsed:.1f}s)")
        return True

    print(f"❌ FAILED (exit {proc.returncode}) ({elapsed:.1f}s)")
    if fail_fast:
        raise RuntimeError(f"Step failed: {step.name} ({step.module})")
    return False


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Run daily YouTube warehouse pipeline (no Airflow).")
    parser.add_argument(
        "--skip-discovery",
        action="store_true",
        help="Skip video discovery step (recommended for most daily runs).",
    )
    parser.add_argument(
        "--only",
        choices=["all", "snapshots", "builds"],
        default="all",
        help="Run only part of the pipeline.",
    )
    parser.add_argument(
        "--fail-fast",
        choices=["true", "false"],
        default="true",
        help="Stop at first failure (true) or continue and report failures (false).",
    )

    args = parser.parse_args(argv)
    fail_fast = args.fail_fast == "true"

    # IMPORTANT:
    # Update these module names to match your actual filenames if different.
    # Example: src/snapshot_videos.py -> module "src.snapshot_videos"
    discovery_steps = [
        Step(name="Discover channel videos (uploads playlist scan)", module="src.discover_videos"),
    ]

    snapshot_steps = [
        Step(name="Snapshot channels -> raw.channel_snapshot", module="src.snapshot_channels"),
        Step(name="Snapshot videos -> raw.video_snapshot", module="src.snapshot_videos"),
    ]

    build_steps = [
        Step(name="Build dim_date", module="src.build_dim_date"),
        Step(name="Build dim_channel (SCD1)", module="src.build_dim_channel"),
        Step(name="Build dim_video (SCD1)", module="src.build_dim_video"),
        Step(name="Build fact_video_daily", module="src.build_fact_video_daily"),
        Step(name="Build fact_channel_daily", module="src.build_fact_channel_daily"),
    ]

    steps: List[Step] = []

    if args.only == "all" and not args.skip_discovery:
        steps.extend(discovery_steps)

    if args.only in ("all", "snapshots"):
        steps.extend(snapshot_steps)

    if args.only in ("all", "builds"):
        steps.extend(build_steps)

    print("\n############################")
    print("# YouTube Daily Pipeline Run")
    print("############################")

    start_all = time.time()
    ok_count = 0
    fail_count = 0

    for step in steps:
        try:
            ok = run_step(step, fail_fast=fail_fast)
            if ok:
                ok_count += 1
            else:
                fail_count += 1
        except Exception as e:
            # fail-fast mode ends here
            print(f"\nPIPELINE STOPPED: {e}")
            return 1

    elapsed_all = time.time() - start_all
    print("\n============================")
    print(f"Pipeline finished in {elapsed_all:.1f}s")
    print(f"Steps OK: {ok_count}")
    print(f"Steps FAILED: {fail_count}")
    print("============================")

    return 0 if fail_count == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
