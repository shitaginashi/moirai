import argparse
import fcntl
import subprocess
import sys
import time
from pathlib import Path

LOCK_PATH = Path("/tmp/ds0p_harness.lock")


def acquire_lock():
    fp = LOCK_PATH.open("w")
    try:
        fcntl.flock(fp.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        fp.close()
        raise RuntimeError("Another harness instance holds the lock; exiting loudly.")
    return fp


def run_stage(name: str, cmd: list[str], dry_run: bool) -> None:
    final_cmd = cmd + (["--dry-run"] if dry_run else [])
    proc = subprocess.run(final_cmd, capture_output=True, text=True)
    if proc.returncode != 0:
        raise RuntimeError(f"Stage '{name}' failed ({proc.returncode}): {proc.stderr.strip()}")


def run_tick(dry_run: bool, min_gap_sec: int, last_publish_ts: float) -> float:
    run_stage("harvester", [sys.executable, "harvester.py"], dry_run=False)
    run_stage("kuma", [sys.executable, "kuma.py"], dry_run=False)
    run_stage("herald", [sys.executable, "herald.py"], dry_run=False)

    elapsed = time.monotonic() - last_publish_ts
    if elapsed < min_gap_sec:
        time.sleep(min_gap_sec - elapsed)

    run_stage("publish", [sys.executable, "publish.py"], dry_run=dry_run)
    return time.monotonic()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--interval-sec", type=int, default=900)
    parser.add_argument("--min-gap-sec", type=int, default=900)
    args = parser.parse_args()

    lock_fp = acquire_lock()
    last_publish_ts = 0.0
    try:
        while True:
            last_publish_ts = run_tick(args.dry_run, args.min_gap_sec, last_publish_ts)
            if args.once:
                break
            time.sleep(args.interval_sec)
    finally:
        fcntl.flock(lock_fp.fileno(), fcntl.LOCK_UN)
        lock_fp.close()


if __name__ == "__main__":
    main()