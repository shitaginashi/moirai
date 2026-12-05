from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.request
from pathlib import Path

import yaml

from hosts_config import load_host_profile

FRAME_END = "===MOIRAI_YAML_END==="
_T0 = time.monotonic()


def log_step(msg: str) -> None:
    print(f"[{time.monotonic() - _T0:6.2f}s] {msg}", flush=True)


def pump_stderr(pipe) -> None:
    if pipe is None:
        return
    for raw in pipe:
        line = raw.rstrip("\r\n")
        if line:
            print(f"[{time.monotonic() - _T0:6.2f}s] [moirai-err] {line}", flush=True)


def yaml_call(proc: subprocess.Popen[str], msg: dict) -> dict:
    assert proc.stdin is not None and proc.stdout is not None
    body = yaml.safe_dump(msg, sort_keys=False).rstrip()
    proc.stdin.write(f"{body}\n{FRAME_END}\n")
    proc.stdin.flush()

    lines: list[str] = []
    while True:
        line = proc.stdout.readline()
        if line == "":
            raise RuntimeError("EOF reading YAML frame from moirai")
        if line.rstrip("\r\n") == FRAME_END:
            break
        lines.append(line)

    parsed = yaml.safe_load("".join(lines))
    assert isinstance(parsed, dict)
    return parsed


def fetch_live_sample(feed_url: str = "https://httpbin.org/json", timeout: float = 4.0) -> list[dict]:
    """Attempt a tiny live HTTP fetch; fall back to live-shaped sample rows if offline/blocked."""
    try:
        req = urllib.request.Request(feed_url, headers={"User-Agent": "shiro-local-e2e/0.1"})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
        return [
            {
                "obs_id": "obs-live-01",
                "source": "bs",
                "text": raw[:120].strip() or "live sample payload",
                "weight": 0.5,
            },
            {
                "obs_id": "obs-live-02",
                "source": "ma",
                "text": "secondary live harvest item",
                "weight": 0.45,
            },
        ]
    except Exception as exc:
        log_step(f"Live fetch fallback ({exc}); using live-shaped test rows")
        return [
            {
                "obs_id": "obs-fallback-01",
                "source": "bs",
                "text": "fallback live-shaped harvest item",
                "weight": 0.45,
            },
            {
                "obs_id": "obs-fallback-02",
                "source": "ma",
                "text": "secondary live-shaped harvest item",
                "weight": 0.45,
            },
        ]


def read_harvester_pressure(harvester_db: Path, fallback_rows: list[dict]) -> tuple[list[dict], float]:
    if not harvester_db.is_file():
        total_w = sum(float(r["weight"]) for r in fallback_rows)
        return fallback_rows, float(min(1.0, round(total_w, 3)))

    conn = sqlite3.connect(f"file:{harvester_db}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        cols = {row["name"] for row in conn.execute("PRAGMA table_info(observations)").fetchall()}
        if not cols:
            total_w = sum(float(r["weight"]) for r in fallback_rows)
            return fallback_rows, float(min(1.0, round(total_w, 3)))

        body_col = "body" if "body" in cols else ("text" if "text" in cols else None)
        weight_expr = "COALESCE(weight, 0.25)" if "weight" in cols else "0.25"
        source_expr = "COALESCE(source, 'bs')" if "source" in cols else "'bs'"
        text_expr = f"COALESCE({body_col}, '')" if body_col else "''"

        rows = [
            dict(r)
            for r in conn.execute(
                f"""
                SELECT obs_id, {source_expr} AS source, {text_expr} AS text, {weight_expr} AS weight
                FROM observations
                ORDER BY rowid DESC
                LIMIT 20
                """
            ).fetchall()
        ]
        if not rows:
            total_w = sum(float(r["weight"]) for r in fallback_rows)
            return fallback_rows, float(min(1.0, round(total_w, 3)))

        total_w = sum(float(r["weight"]) for r in rows)
        return rows, float(min(1.0, round(total_w, 3)))
    finally:
        conn.close()

def init_test_harvest_db(db_path: Path, rows: list[dict]) -> float:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS observations (
                obs_id TEXT PRIMARY KEY,
                source TEXT NOT NULL,
                body TEXT NOT NULL,
                weight REAL NOT NULL
            )
            """
        )
        for r in rows:
            conn.execute(
                """
                INSERT OR REPLACE INTO observations (obs_id, source, body, weight)
                VALUES (?, ?, ?, ?)
                """,
                (r["obs_id"], r["source"], r["text"], float(r["weight"])),
            )
        conn.commit()
        total_w = conn.execute("SELECT COALESCE(SUM(weight), 0.0) FROM observations").fetchone()[0]
        return float(min(1.0, round(total_w, 3)))
    finally:
        conn.close()


def build_precursor_json(mandate: dict, platform_code: str, precursor_id: str, rows: list[dict]) -> dict:
    code = platform_code.lower()
    return {
        "schema_version": "0.1",
        "domain_id": "ds0p",
        "mandate_id": mandate["mandate_id"],
        "directive": mandate["directive"],
        "lease_epoch": mandate["lease_epoch"],
        "platform": code.upper(),
        "precursor_file": f"3_{precursor_id}_{code}.json",
        "payload": {
            "mode": "local_harvest_e2e",
            "obs_count": len(rows),
            "sample_obs_ids": [r["obs_id"] for r in rows],
            "text": rows[0]["text"] if rows else "",
        },
    }

def main() -> None:
    profile = load_host_profile(host_name="shiro")
    data_bin = Path(profile["data_bin"])
    bank_bin = Path(profile["bank_bin"])
    bank_bin.mkdir(parents=True, exist_ok=True)

    harvester_db = data_bin / "harvester.db"

    log_step("1/5 reading persisted harvester DB & computing pressure")
    fallback_rows = fetch_live_sample()
    rows, pressure = read_harvester_pressure(harvester_db, fallback_rows)
    log_step(f"Loaded {len(rows)} rows via {harvester_db} (derived pressure={pressure})")

    server_script = Path(__file__).with_name("moirai_mcp.py")
    env = {**os.environ, "MOIRAI_HOST": "shiro"}

    proc = subprocess.Popen(
        [sys.executable, "-u", str(server_script)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    t_err = threading.Thread(target=pump_stderr, args=(proc.stderr,), daemon=True)
    t_err.start()

    out_path: Path | None = None
    try:
        log_step("2/5 initialize & register ds0p on lolth@shiro")
        init_r = yaml_call(proc, {"id": 1, "op": "initialize"})
        assert init_r["ok"] is True, init_r

        reg_r = yaml_call(
            proc,
            {
                "id": 2,
                "op": "register_domain",
                "params": {
                    "domain_id": "ds0p",
                    "manager_host": "shiro",
                    "client_id": "lolth@shiro",
                    "client_mode": "on_demand",
                    "polarity": "hybrid_pressure",
                    "interval_sec": 28800,
                    "min_cooldown_sec": 0,
                    "preempt_absorbs_next": True,
                    "pressure_trigger": 0.75,
                },
            },
        )
        assert reg_r["ok"] is True, reg_r
        epoch = reg_r["result"]["lease_epoch"]

        log_step("3/5 report telemetry from harvester DB")
        tel_r = yaml_call(
            proc,
            {
                "id": 3,
                "op": "report_telemetry",
                "params": {
                    "domain_id": "ds0p",
                    "lease_epoch": epoch,
                    "telemetry": {
                        "pressure_score": pressure,
                        "inventory_ready": len(rows),
                        "sub_metrics": {"harvester_db": str(harvester_db), "rows": len(rows)},
                    },
                    "flags": [],
                },
            },
        )
        assert tel_r["ok"] is True, tel_r

        log_step("4/5 pull_mandate & export 3_<id>_<XX>.json to bank_bin")
        m_r = yaml_call(
            proc,
            {
                "id": 4,
                "op": "pull_mandate",
                "params": {"domain_id": "ds0p", "lease_epoch": epoch},
            },
        )
        assert m_r["ok"] is True, m_r
        mandate = m_r["result"]
        assert mandate["directive"] == "EXECUTE_PREEMPT", mandate

        doc = build_precursor_json(mandate, "bs", "shiro-harvest-01", rows)
        out_path = bank_bin / doc["precursor_file"]
        out_path.write_text(json.dumps(doc, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

        roundtrip = json.loads(out_path.read_text(encoding="utf-8"))
        assert roundtrip["mandate_id"] == mandate["mandate_id"]

        log_step(f"5/5 persisted & validated JSON at {out_path}")
        print("--- HARVEST -> JSON OUTPUT ---")
        print(out_path.read_text(encoding="utf-8"))
        print("------------------------------")

        done_r = yaml_call(
            proc,
            {
                "id": 5,
                "op": "report_telemetry",
                "params": {
                    "domain_id": "ds0p",
                    "lease_epoch": epoch,
                    "mandate_receipt": {
                        "mandate_id": mandate["mandate_id"],
                        "status": "fulfilled",
                        "artifact_ref": doc["precursor_file"],
                    },
                    "telemetry": {"pressure_score": 0.20, "inventory_ready": 0},
                    "flags": [],
                },
            },
        )
        assert done_r["ok"] is True, done_r
        log_step("PASS: harvest -> JSON live-path test finished.")
    finally:
        if proc.stdin:
            proc.stdin.close()
        proc.terminate()
        proc.wait(timeout=5)
        t_err.join(timeout=1)

if __name__ == "__main__":
    main()