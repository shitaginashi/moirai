from __future__ import annotations

"""Deterministic plumbing smoke test for persisted observations -> Moirai -> JSON receipt.

This intentionally does NOT harvest remote data, run kuma/projection, or exercise envoy.
It uses a temporary SQLite fixture and temporary Moirai data/bank directories so it
cannot mutate the host's real registry or artifact bank.
"""

import json
import math
import os
import queue
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

import yaml

FRAME_END = "===MOIRAI_YAML_END==="
PRESSURE_TRIGGER = 0.75
OBSERVATION_LIMIT = 20
_T0 = time.monotonic()


def log_step(message: str) -> None:
    print(f"[{time.monotonic() - _T0:6.2f}s] {message}", flush=True)


def pump_stderr(pipe, output: queue.Queue[str]) -> None:
    if pipe is None:
        return
    for raw in pipe:
        line = raw.rstrip("\r\n")
        if line:
            output.put(line)
            print(f"[moirai-err] {line}", file=sys.stderr, flush=True)


def read_observations(db_path: Path, limit: int = OBSERVATION_LIMIT) -> list[dict[str, Any]]:
    """Read a bounded, normalized sample from the harvester's observations table.

    This is plumbing only: weights are treated as already-computed input telemetry;
    no projection/scoring algorithm is implemented or claimed here.
    """
    if not db_path.is_file():
        raise FileNotFoundError(f"Expected persisted harvester database: {db_path}")
    if limit <= 0:
        raise ValueError("limit must be positive")

    uri = db_path.resolve().as_uri() + "?mode=ro"
    conn = sqlite3.connect(uri, uri=True)
    conn.row_factory = sqlite3.Row
    try:
        columns = {
            row["name"]
            for row in conn.execute("PRAGMA table_info(observations)").fetchall()
        }
        if not columns:
            raise ValueError("harvester database has no observations table")
        if "obs_id" not in columns:
            raise ValueError("observations table is missing required obs_id column")

        body_column = "body" if "body" in columns else ("text" if "text" in columns else None)
        source_expr = "COALESCE(source, 'unknown')" if "source" in columns else "'unknown'"
        weight_expr = "COALESCE(weight, 0.0)" if "weight" in columns else "0.0"
        body_expr = f"COALESCE({body_column}, '')" if body_column else "''"
        rows = conn.execute(
            f"""
            SELECT obs_id, {source_expr} AS source, {body_expr} AS text,
                   {weight_expr} AS weight
            FROM observations
            ORDER BY rowid DESC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()

        normalized: list[dict[str, Any]] = []
        for row in rows:
            weight = float(row["weight"])
            if not math.isfinite(weight) or weight < 0:
                raise ValueError(f"Invalid observation weight for {row['obs_id']!r}: {weight}")
            normalized.append(
                {
                    "obs_id": str(row["obs_id"]),
                    "source": str(row["source"]),
                    "text": str(row["text"]),
                    "weight": weight,
                }
            )
        if not normalized:
            raise ValueError("observations table is empty; refusing to fabricate fallback input")
        return normalized
    finally:
        conn.close()


def pressure_from_input_weights(rows: list[dict[str, Any]]) -> float:
    """Bound the supplied aggregate input signal to the governor's [0, 1] range."""
    return round(min(1.0, sum(float(row["weight"]) for row in rows)), 3)


def yaml_call(proc: subprocess.Popen[str], message: dict[str, Any]) -> dict[str, Any]:
    if proc.stdin is None or proc.stdout is None:
        raise RuntimeError("Moirai subprocess pipes were not created")
    body = yaml.safe_dump(message, sort_keys=False).rstrip()
    proc.stdin.write(f"{body}\n{FRAME_END}\n")
    proc.stdin.flush()

    lines: list[str] = []
    while True:
        line = proc.stdout.readline()
        if line == "":
            raise RuntimeError("EOF while waiting for a Moirai YAML frame")
        if line.rstrip("\r\n") == FRAME_END:
            break
        lines.append(line)

    response = yaml.safe_load("".join(lines))
    if not isinstance(response, dict):
        raise RuntimeError(f"Expected mapping response from Moirai; got {type(response).__name__}")
    if response.get("id") != message.get("id"):
        raise RuntimeError(f"Moirai response id mismatch: expected {message.get('id')!r}, got {response.get('id')!r}")
    if response.get("ok") is not True:
        raise RuntimeError(f"Moirai rejected {message.get('op')!r}: {response.get('error', response)!r}")
    return response


def make_artifact(mandate: dict[str, Any], rows: list[dict[str, Any]]) -> dict[str, Any]:
    """Build a plumbing fixture artifact, not a projection or publishable payload."""
    filename = "3_h2j-plumbing-smoke_bs.json"
    return {
        "schema_version": "0.1",
        "domain_id": "h2j-plumbing-smoke",
        "mandate_id": mandate["mandate_id"],
        "directive": mandate["directive"],
        "lease_epoch": mandate["lease_epoch"],
        "platform": "BS",
        "precursor_file": filename,
        "payload": {
            "mode": "plumbing_smoke_fixture",
            "observation_count": len(rows),
            "observation_ids": [row["obs_id"] for row in rows],
        },
    }


def seed_fixture(db_path: Path) -> None:
    """Create deterministic input in the shape this harness consumes."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            """
            CREATE TABLE observations (
                obs_id TEXT PRIMARY KEY,
                source TEXT NOT NULL,
                body TEXT NOT NULL,
                weight REAL NOT NULL
            )
            """
        )
        conn.executemany(
            "INSERT INTO observations (obs_id, source, body, weight) VALUES (?, ?, ?, ?)",
            [
                ("fixture-001", "fixture", "first persisted fixture row", 0.40),
                ("fixture-002", "fixture", "second persisted fixture row", 0.40),
            ],
        )


def run_smoke() -> Path:
    repo_dir = Path(__file__).resolve().parent
    server_script = repo_dir / "moirai_mcp.py"
    if not server_script.is_file():
        raise FileNotFoundError(f"Moirai server script not found: {server_script}")

    with tempfile.TemporaryDirectory(prefix="h2j-plumbing-") as temp_dir:
        root = Path(temp_dir)
        data_root = root / "data"
        data_root.mkdir()
        bank_dir = root / "bank"
        bank_dir.mkdir()
        fixture_db = root / "fixture" / "harvester.db"
        seed_fixture(fixture_db)

        # The server validates these host fields at startup. All paths stay in this
        # temporary directory, and --data-root overrides the profile's data path.
        hosts_file = root / "hosts.yml"
        hosts_file.write_text(
            yaml.safe_dump(
                {
                    "default_target": "smoke",
                    "targets": {
                        "smoke": {
                            "data_bin": str(data_root),
                            "bank_bin": str(bank_dir),
                            "lolth_bin": str(repo_dir / "lolth-not-used-by-smoke"),
                        }
                    },
                },
                sort_keys=False,
            ),
            encoding="utf-8",
        )

        rows = read_observations(fixture_db)
        pressure = pressure_from_input_weights(rows)
        if pressure < PRESSURE_TRIGGER:
            raise AssertionError(f"Fixture pressure {pressure} did not reach test trigger {PRESSURE_TRIGGER}")
        log_step(f"Read {len(rows)} fixture rows; input pressure={pressure:.3f} (no projection performed)")

        env = {**os.environ, "MOIRAI_HOST": "smoke"}
        proc = subprocess.Popen(
            [
                sys.executable,
                "-u",
                str(server_script),
                "--host",
                "smoke",
                "--hosts-file",
                str(hosts_file),
                "--data-root",
                str(data_root),
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
            env=env,
            cwd=repo_dir,
        )
        stderr_lines: queue.Queue[str] = queue.Queue()
        stderr_thread = threading.Thread(target=pump_stderr, args=(proc.stderr, stderr_lines), daemon=True)
        stderr_thread.start()
        artifact_path: Path | None = None

        try:
            yaml_call(proc, {"id": 1, "op": "initialize"})
            registration = yaml_call(
                proc,
                {
                    "id": 2,
                    "op": "register_domain",
                    "params": {
                        "domain_id": "h2j-plumbing-smoke",
                        "manager_host": "smoke",
                        "client_id": "h2j-smoke@local",
                        "client_mode": "on_demand",
                        "polarity": "hybrid_pressure",
                        "interval_sec": 28800,
                        "min_cooldown_sec": 0,
                        "preempt_absorbs_next": True,
                        "pressure_trigger": PRESSURE_TRIGGER,
                    },
                },
            )["result"]
            epoch = registration["lease_epoch"]

            yaml_call(
                proc,
                {
                    "id": 3,
                    "op": "report_telemetry",
                    "params": {
                        "domain_id": "h2j-plumbing-smoke",
                        "lease_epoch": epoch,
                        "telemetry": {
                            "pressure_score": pressure,
                            "inventory_ready": len(rows),
                            "sub_metrics": {
                                "source": "temporary_sqlite_fixture",
                                "projection_performed": False,
                                "observation_count": len(rows),
                            },
                        },
                        "flags": [],
                    },
                },
            )

            mandate = yaml_call(
                proc,
                {
                    "id": 4,
                    "op": "pull_mandate",
                    "params": {"domain_id": "h2j-plumbing-smoke", "lease_epoch": epoch},
                },
            )["result"]
            if mandate.get("directive") != "EXECUTE_PREEMPT":
                raise AssertionError(f"Expected EXECUTE_PREEMPT from fixture pressure, got {mandate!r}")

            artifact = make_artifact(mandate, rows)
            artifact_path = bank_dir / artifact["precursor_file"]
            artifact_path.write_text(json.dumps(artifact, indent=2) + "\n", encoding="utf-8")
            decoded = json.loads(artifact_path.read_text(encoding="utf-8"))
            if decoded["mandate_id"] != mandate["mandate_id"] or decoded["payload"]["observation_count"] != len(rows):
                raise AssertionError("Artifact round-trip did not preserve mandate and input fixture metadata")

            yaml_call(
                proc,
                {
                    "id": 5,
                    "op": "report_telemetry",
                    "params": {
                        "domain_id": "h2j-plumbing-smoke",
                        "lease_epoch": epoch,
                        "mandate_receipt": {
                            "mandate_id": mandate["mandate_id"],
                            "status": "fulfilled",
                            "artifact_ref": artifact["precursor_file"],
                        },
                        "telemetry": {"pressure_score": 0.0, "inventory_ready": 0},
                        "flags": [],
                    },
                },
            )

            # Verify persisted registry outcome, not just successful RPC responses.
            registry_path = data_root / "moirai" / "registry.db"
            with sqlite3.connect(registry_path) as conn:
                stored = conn.execute(
                    "SELECT status, artifact_ref FROM mandates WHERE mandate_id = ?",
                    (mandate["mandate_id"],),
                ).fetchone()
            if stored != ("fulfilled", artifact["precursor_file"]):
                raise AssertionError(f"Unexpected persisted receipt state: {stored!r}")

            log_step(f"PASS: plumbing smoke completed; isolated artifact at {artifact_path}")
            # The temporary directory is removed on exit; return a display path only.
            return artifact_path
        finally:
            if proc.stdin:
                proc.stdin.close()
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
            stderr_thread.join(timeout=1)


def main() -> int:
    try:
        run_smoke()
    except Exception as exc:
        print(f"FAIL: plumbing smoke: {exc}", file=sys.stderr, flush=True)
        return 1
    print("PASS: deterministic Moirai plumbing smoke (not a projection test)", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
