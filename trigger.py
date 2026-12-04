from __future__ import annotations

import argparse
import fcntl
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

RC_OK = 0
RC_STAGE_FAIL = 1
RC_USAGE = 2
RC_LOCKED = 10
RC_CONFIG_MISSING = 20


def utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def acquire_lock(lock_path: Path):
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fp = lock_path.open("w", encoding="utf-8")
    try:
        fcntl.flock(fp.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        fp.write(f"{os.getpid()}\n")
        fp.flush()
    except BlockingIOError:
        fp.close()
        return None
    return fp


def append_log(log_path: Path, event: dict) -> None:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open("a", encoding="utf-8") as fp:
        fp.write(json.dumps(event, sort_keys=True) + "\n")


def run_tick(
    data_root: Path,
    lolth_bin: str,
    harvest: bool,
    dry_run: bool,
    target_ready: int,
    emit_limit: int,
    json_log: bool,
) -> int:
    work_dir = data_root / "work"
    logs_dir = data_root / "logs"
    lock_fp = acquire_lock(work_dir / "moirai.lock")
    if lock_fp is None:
        if json_log:
            print(json.dumps({"ts": utc_iso(), "event": "skip_locked", "rc": RC_LOCKED}))
        return RC_LOCKED

    started_at = utc_iso()
    t0 = time.monotonic()
    try:
        cmd = [
            lolth_bin,
            "--data-root", str(data_root),
            "--target-ready", str(target_ready),
            "--emit-limit", str(emit_limit),
        ]
        if harvest:
            cmd.append("--harvest")
        if dry_run:
            cmd.append("--dry-run")

        proc = subprocess.run(cmd, capture_output=True, text=True)
        duration_ms = int((time.monotonic() - t0) * 1000)

        event = {
            "started_at": started_at,
            "finished_at": utc_iso(),
            "duration_ms": duration_ms,
            "harvest": harvest,
            "dry_run": dry_run,
            "lolth_rc": proc.returncode,
            "stderr": proc.stderr.strip() if proc.returncode != 0 else "",
        }
        log_file = logs_dir / ("moirai_dryrun.jsonl" if dry_run else "moirai.jsonl")
        append_log(log_file, event)

        if json_log:
            print(json.dumps(event))
        elif proc.stdout.strip():
            print(proc.stdout.strip())

        if proc.returncode != 0:
            if proc.stderr.strip():
                print(proc.stderr.strip(), file=sys.stderr)
            return RC_STAGE_FAIL
        return RC_OK
    finally:
        fcntl.flock(lock_fp.fileno(), fcntl.LOCK_UN)
        lock_fp.close()

def main() -> int:
    parser = argparse.ArgumentParser(prog="moirai")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--once", action="store_true", default=True)
    mode.add_argument("--loop", action="store_true")
    parser.add_argument("--interval-sec", type=int, default=28800, help="8h default interval for --loop")
    parser.add_argument("--data-root", type=Path, default=Path("/home/kuro/data"))
    parser.add_argument("--lolth-bin", default="lolth")
    parser.add_argument("--harvest", action="store_true", help="Instruct lolth to run sisyphus harvest")
    parser.add_argument("--mode", choices=["crawl", "harvest"], default="crawl")  # <-- 1. Add flag here
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--target-ready", type=int, default=4)
    parser.add_argument("--emit-limit", type=int, default=2)
    parser.add_argument("--json-log", action="store_true")
    args = parser.parse_args()

    do_harvest = args.harvest or (args.mode == "harvest")  # <-- 2. Resolve mode here

    if not args.data_root.is_dir():
        print(f"Missing data root: {args.data_root}", file=sys.stderr)
        return RC_CONFIG_MISSING

    if not args.loop:
        return run_tick(
            data_root=args.data_root,
            lolth_bin=args.lolth_bin,
            harvest=do_harvest,  # <-- 3. Pass do_harvest instead of args.harvest
            dry_run=args.dry_run,
            target_ready=args.target_ready,
            emit_limit=args.emit_limit,
            json_log=args.json_log,
        )

    while True:
        rc = run_tick(
            data_root=args.data_root,
            lolth_bin=args.lolth_bin,
            harvest=do_harvest,  # <-- 4. Pass do_harvest here too
            dry_run=args.dry_run,
            target_ready=args.target_ready,
            emit_limit=args.emit_limit,
            json_log=args.json_log,
        )
        if rc not in (RC_OK, RC_LOCKED):
            return rc
        time.sleep(args.interval_sec)
        
if __name__ == "__main__":
    sys.exit(main())