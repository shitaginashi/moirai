from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from hosts_config import load_host_profile

import yaml

profile = load_host_profile(host_name="shiro")
data_bin = Path(profile["data_bin"])
bank_bin = Path(profile["bank_bin"])
bank_bin.mkdir(parents=True, exist_ok=True)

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


def emulate_kuma_projection(mock_rows: list[dict]) -> tuple[bool, float, list[dict]]:
    """Native local projection emulator: stalls when mock DB has insufficient projection signal."""
    if not mock_rows:
        return False, 0.0, [
            {
                "code": "PROJECTION_STALLED",
                "severity": "warn",
                "context_slice": "kuma:mock_db:empty_projection",
            }
        ]
    score = min(1.0, round(sum(r.get("weight", 0.25) for r in mock_rows), 3))
    return True, score, []


def hydrate_json_payload(mandate: dict, platform: str = "BS", precursor_id: str = "mock-001") -> dict:
    """JSON boundary artifact for envoy / downstream consumer."""
    return {
        "schema_version": "0.1",
        "domain_id": "ds0p",
        "mandate_id": mandate["mandate_id"],
        "directive": mandate["directive"],
        "lease_epoch": mandate["lease_epoch"],
        "platform": platform,
        "precursor_file": f"3_{precursor_id}_{platform.lower()}.json",
        "payload": {
            "mode": "dry_run_local_e2e",
            "text": "Mock projection E2E payload from shiro.",
        },
    }


def main() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        data_root = Path(tmp)
        server_script = Path(__file__).with_name("moirai_mcp.py")
        env = {**os.environ, "MOIRAI_DATA_ROOT": str(data_root)}

        proc = subprocess.Popen(
            [sys.executable, str(server_script)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        t_err = threading.Thread(target=pump_stderr, args=(proc.stderr,), daemon=True)
        t_err.start()

        try:
            log_step("1/5 initialize moirai (native YAML)")
            init_r = yaml_call(proc, {"id": 1, "op": "initialize"})
            assert init_r["ok"] is True

            log_step("2/5 register ds0p on lolth@shiro")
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
                        "min_cooldown_sec": 7200,
                        "preempt_absorbs_next": True,
                        "pressure_trigger": 0.75,
                    },
                },
            )
            assert reg_r["ok"] is True
            epoch = reg_r["result"]["lease_epoch"]

            log_step("3/5 emulate kuma projection stall (empty mock rows)")
            projected_ok, pressure, flags = emulate_kuma_projection([])
            tel_stall = yaml_call(
                proc,
                {
                    "id": 3,
                    "op": "report_telemetry",
                    "params": {
                        "domain_id": "ds0p",
                        "lease_epoch": epoch,
                        "telemetry": {
                            "pressure_score": pressure,
                            "inventory_ready": 0,
                            "sub_metrics": {"projection_ok": projected_ok, "mock_rows": 0},
                        },
                        "flags": flags,
                    },
                },
            )
            assert tel_stall["ok"] is True

            log_step("4/5 emulate mock projection spike -> pull_mandate -> hydrate JSON")
            _, spike_pressure, _ = emulate_kuma_projection(
                [{"weight": 0.45}, {"weight": 0.45}]
            )
            yaml_call(
                proc,
                {
                    "id": 4,
                    "op": "report_telemetry",
                    "params": {
                        "domain_id": "ds0p",
                        "lease_epoch": epoch,
                        "telemetry": {
                            "pressure_score": spike_pressure,
                            "inventory_ready": 2,
                            "sub_metrics": {"projection_ok": True, "mock_rows": 2},
                        },
                        "flags": [],
                    },
                },
            )

            m_resp = yaml_call(
                proc,
                {
                    "id": 5,
                    "op": "pull_mandate",
                    "params": {"domain_id": "ds0p", "lease_epoch": epoch},
                },
            )
            assert m_resp["ok"] is True
            mandate = m_resp["result"]
            assert mandate["directive"] == "EXECUTE_PREEMPT"

            json_out = hydrate_json_payload(mandate, platform="BS", precursor_id="shiro-mock-01")
            out_json_path = data_root / "moirai" / "e2e_payload.json"
            out_json_path.write_text(json.dumps(json_out, indent=2) + "\n", encoding="utf-8")

            json_out = hydrate_json_payload(mandate, platform="BS", precursor_id="shiro-mock-01")
            out_json_path = bank_bin / json_out["precursor_file"]
            out_json_path.write_text(json.dumps(json_out, indent=2) + "\n", encoding="utf-8")
            log_step(f"5/5 exported precursor JSON to {out_json_path}")

            log_step("5/5 review generated JSON output")
            print("--- GENERATED JSON OUTPUT ---")
            print(out_json_path.read_text(encoding="utf-8"))
            print("-----------------------------")

            yaml_call(
                proc,
                {
                    "id": 6,
                    "op": "report_telemetry",
                    "params": {
                        "domain_id": "ds0p",
                        "lease_epoch": epoch,
                        "mandate_receipt": {
                            "mandate_id": mandate["mandate_id"],
                            "status": "fulfilled",
                            "artifact_ref": json_out["precursor_file"],
                        },
                        "telemetry": {"pressure_score": 0.25, "inventory_ready": 1},
                        "flags": [],
                    },
                },
            )
            log_step("PASS: local E2E with mock projection & JSON review complete.")
        finally:
            if proc.stdin:
                proc.stdin.close()
            proc.terminate()
            proc.wait(timeout=5)
            t_err.join(timeout=1)


if __name__ == "__main__":
    main()