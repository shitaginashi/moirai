from __future__ import annotations

"""Mocked projection -> Moirai -> JSON receipt diagnostic.

This is a plumbing diagnostic, NOT a projection/library test and NOT a publish test.
It uses synthetic observations, a deliberately simple mock projection, and a forced
pressure value to exercise the governor's mandate branch. The generated JSON is
explicitly marked invalid for downstream publishing. All files and the registry are
created under a temporary directory and removed when the command exits.
"""

import argparse
import json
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
DOMAIN_ID = "h2j-mock-projection"
PRESSURE_TRIGGER = 0.75
DEFAULT_MOCK_PRESSURE = 0.90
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


def seed_fixture(db_path: Path) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            """
            CREATE TABLE observations (
                obs_id TEXT PRIMARY KEY,
                source TEXT NOT NULL,
                body TEXT NOT NULL
            )
            """
        )
        conn.executemany(
            "INSERT INTO observations (obs_id, source, body) VALUES (?, ?, ?)",
            [
                ("fixture-001", "fixture", "synthetic observation: candidate alpha"),
                ("fixture-002", "fixture", "synthetic observation: candidate beta"),
            ],
        )


def read_fixture(db_path: Path) -> list[dict[str, str]]:
    uri = db_path.resolve().as_uri() + "?mode=ro"
    with sqlite3.connect(uri, uri=True) as conn:
        conn.row_factory = sqlite3.Row
        columns = {row["name"] for row in conn.execute("PRAGMA table_info(observations)")}
        if not {"obs_id", "source", "body"}.issubset(columns):
            raise ValueError("fixture observations table does not match expected diagnostic schema")
        return [
            {"obs_id": row["obs_id"], "source": row["source"], "text": row["body"]}
            for row in conn.execute(
                "SELECT obs_id, source, body FROM observations ORDER BY rowid"
            )
        ]


def mock_projection(rows: list[dict[str, str]]) -> dict[str, Any]:
    """Stand-in for projection plumbing only; intentionally no mature scoring logic."""
    if not rows:
        return {
            "projection_ok": False,
            "candidate_ids": [],
            "flags": [{
                "code": "PROJECTION_STALLED",
                "severity": "warn",
                "context_slice": "h2j:mock_projection:no_input_rows",
            }],
        }
    return {
        "projection_ok": True,
        "candidate_ids": [row["obs_id"] for row in rows],
        "flags": [],
    }


def yaml_call(proc: subprocess.Popen[str], message: dict[str, Any]) -> dict[str, Any]:
    if proc.stdin is None or proc.stdout is None:
        raise RuntimeError("Moirai subprocess pipes were not created")
    proc.stdin.write(yaml.safe_dump(message, sort_keys=False).rstrip() + f"\n{FRAME_END}\n")
    proc.stdin.flush()

    lines: list[str] = []
    while True:
        line = proc.stdout.readline()
        if line == "":
            raise RuntimeError(f"EOF waiting for Moirai response to {message.get('op')!r}")
        if line.rstrip("\r\n") == FRAME_END:
            break
        lines.append(line)

    response = yaml.safe_load("".join(lines))
    if not isinstance(response, dict):
        raise RuntimeError(f"Expected YAML mapping response, got {type(response).__name__}")
    if response.get("id") != message.get("id"):
        raise RuntimeError(f"Response ID mismatch: expected {message.get('id')!r}, got {response.get('id')!r}")
    if response.get("ok") is not True:
        raise RuntimeError(f"Moirai rejected {message.get('op')!r}: {response.get('error', response)!r}")
    return response


def make_nonpublishable_artifact(mandate: dict[str, Any], projection: dict[str, Any]) -> dict[str, Any]:
    filename = "h2j_mock_projection_INVALID_FOR_PUBLISHING.json"
    return {
        "schema_version": "diagnostic-only",
        "domain_id": DOMAIN_ID,
        "mandate_id": mandate["mandate_id"],
        "directive": mandate["directive"],
        "lease_epoch": mandate["lease_epoch"],
        "platform": "TEST",
        "precursor_file": filename,
        "valid_for_publish": False,
        "test_only": True,
        "payload": {
            "mode": "mock_projection_plumbing_diagnostic",
            "projection_library_used": False,
            "candidate_ids": projection["candidate_ids"],
        },
    }


def run_diagnostic(mock_pressure: float) -> None:
    if not 0.0 <= mock_pressure <= 1.0:
        raise ValueError("--mock-pressure must be between 0 and 1")
    if mock_pressure < PRESSURE_TRIGGER:
        raise ValueError(
            f"--mock-pressure ({mock_pressure}) must reach test trigger ({PRESSURE_TRIGGER})"
        )

    repo_dir = Path(__file__).resolve().parent
    server_script = repo_dir / "moirai_mcp.py"
    if not server_script.is_file():
        raise FileNotFoundError(f"Moirai server script not found: {server_script}")

    with tempfile.TemporaryDirectory(prefix="h2j-mock-projection-") as temp_dir:
        root = Path(temp_dir)
        data_root = root / "data"
        bank_dir = root / "bank"
        data_root.mkdir()
        bank_dir.mkdir()
        fixture_db = root / "fixture" / "harvester.db"
        seed_fixture(fixture_db)
        rows = read_fixture(fixture_db)

        # Demonstrate the mock's stall branch locally; the ready fixture below drives
        # the governor path. Neither branch calls the real projection library.
        stalled = mock_projection([])
        assert stalled["projection_ok"] is False
        assert stalled["flags"][0]["code"] == "PROJECTION_STALLED"
        projection = mock_projection(rows)
        assert projection["projection_ok"] is True
        if not projection["candidate_ids"]:
            raise AssertionError("mock projection reported ready with no candidates")

        log_step(
            f"Mock projection ready: rows={len(rows)}, candidates={len(projection['candidate_ids'])}; "
            f"FORCED mock pressure={mock_pressure:.3f} (trigger={PRESSURE_TRIGGER:.2f})"
        )
        log_step("Projection/library behavior is not under test; artifact is explicitly non-publishable")

        hosts_file = root / "hosts.yml"
        hosts_file.write_text(
            yaml.safe_dump(
                {
                    "default_target": "h2j-test",
                    "targets": {
                        "h2j-test": {
                            "data_bin": str(data_root),
                            "bank_bin": str(bank_dir),
                            "lolth_bin": str(repo_dir / "unused-lolth-placeholder"),
                        }
                    },
                },
                sort_keys=False,
            ),
            encoding="utf-8",
        )
        env = {**os.environ, "MOIRAI_HOST": "h2j-test"}
        proc = subprocess.Popen(
            [
                sys.executable, "-u", str(server_script),
                "--host", "h2j-test",
                "--hosts-file", str(hosts_file),
                "--data-root", str(data_root),
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
            cwd=repo_dir,
            env=env,
        )
        stderr_lines: queue.Queue[str] = queue.Queue()
        stderr_thread = threading.Thread(
            target=pump_stderr, args=(proc.stderr, stderr_lines), daemon=True
        )
        stderr_thread.start()

        try:
            yaml_call(proc, {"id": 1, "op": "initialize"})
            registration = yaml_call(
                proc,
                {
                    "id": 2,
                    "op": "register_domain",
                    "params": {
                        "domain_id": DOMAIN_ID,
                        "manager_host": "h2j-test",
                        "client_id": "h2j-diagnostic@local",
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
                        "domain_id": DOMAIN_ID,
                        "lease_epoch": epoch,
                        "telemetry": {
                            "pressure_score": mock_pressure,
                            "inventory_ready": len(projection["candidate_ids"]),
                            "sub_metrics": {
                                "diagnostic": "h2j_mock_projection",
                                "projection_performed": "mock_only",
                                "candidate_ids": projection["candidate_ids"],
                                "forced_pressure_override": mock_pressure,
                            },
                        },
                        "flags": projection["flags"],
                    },
                },
            )

            mandate = yaml_call(
                proc,
                {
                    "id": 4,
                    "op": "pull_mandate",
                    "params": {"domain_id": DOMAIN_ID, "lease_epoch": epoch},
                },
            )["result"]
            if mandate.get("directive") != "EXECUTE_PREEMPT":
                raise AssertionError(f"Expected EXECUTE_PREEMPT from forced test pressure; got {mandate!r}")

            artifact = make_nonpublishable_artifact(mandate, projection)
            artifact_path = bank_dir / artifact["precursor_file"]
            artifact_path.write_text(json.dumps(artifact, indent=2) + "\n", encoding="utf-8")
            decoded = json.loads(artifact_path.read_text(encoding="utf-8"))
            assert decoded["valid_for_publish"] is False and decoded["test_only"] is True
            assert decoded["mandate_id"] == mandate["mandate_id"]

            yaml_call(
                proc,
                {
                    "id": 5,
                    "op": "report_telemetry",
                    "params": {
                        "domain_id": DOMAIN_ID,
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

            registry_path = data_root / "moirai" / "registry.db"
            with sqlite3.connect(registry_path) as conn:
                stored = conn.execute(
                    "SELECT status, artifact_ref FROM mandates WHERE mandate_id = ?",
                    (mandate["mandate_id"],),
                ).fetchone()
            expected = ("fulfilled", artifact["precursor_file"])
            if stored != expected:
                raise AssertionError(f"Persisted receipt mismatch: expected {expected!r}, got {stored!r}")

            log_step("PASS: mocked projection -> forced trend pressure -> mandate -> diagnostic JSON -> receipt")
            print("--- INVALID / NON-PUBLISHABLE DIAGNOSTIC ARTIFACT ---")
            print(artifact_path.read_text(encoding="utf-8"), end="")
            print("--- END DIAGNOSTIC ARTIFACT (temporary; removed on exit) ---")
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
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--mock-pressure",
        type=float,
        default=DEFAULT_MOCK_PRESSURE,
        help=f"forced test-only pressure score (default {DEFAULT_MOCK_PRESSURE}; must be >= {PRESSURE_TRIGGER})",
    )
    args = parser.parse_args()
    try:
        run_diagnostic(args.mock_pressure)
    except Exception as exc:
        print(f"FAIL: h2j mocked-projection diagnostic: {exc}", file=sys.stderr, flush=True)
        return 1
    print("PASS: h2j plumbing diagnostic only; no mature projection or publishing was tested", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
