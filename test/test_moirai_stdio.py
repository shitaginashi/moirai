from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

import yaml

FRAME_END = "===MOIRAI_YAML_END==="
_T_START = time.monotonic()


def step(msg: str) -> None:
    dt = time.monotonic() - _T_START
    print(f"[{dt:6.2f}s] {msg}", flush=True)


def _pump_stderr(stderr_pipe, prefix: str = "moirai-err") -> None:
    if stderr_pipe is None:
        return
    for raw in stderr_pipe:
        line = raw.rstrip("\r\n")
        if line:
            dt = time.monotonic() - _T_START
            print(f"[{dt:6.2f}s] [{prefix}] {line}", flush=True)


def send_yaml_msg(proc: subprocess.Popen[str], msg: dict) -> dict:
    assert proc.stdin is not None and proc.stdout is not None
    serialized = yaml.safe_dump(msg, sort_keys=False).rstrip()
    proc.stdin.write(f"{serialized}\n{FRAME_END}\n")
    proc.stdin.flush()

    lines: list[str] = []
    while True:
        line = proc.stdout.readline()
        if line == "":
            raise RuntimeError("EOF from moirai stdio server while reading YAML frame.")
        if line.rstrip("\r\n") == FRAME_END:
            break
        lines.append(line)

    parsed = yaml.safe_load("".join(lines))
    assert isinstance(parsed, dict), f"Expected YAML mapping response, got: {type(parsed)}"
    return parsed


def main() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        server_script = Path(__file__).resolve().parent.parent / "moirai_mcp.py"
        env = {
            **os.environ,
            "MOIRAI_DATA_ROOT": str(tmp_path),
        }

        step(f"Spawning moirai with MOIRAI_DATA_ROOT={tmp_path}")
        proc = subprocess.Popen(
            [sys.executable, str(server_script)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        err_thread = threading.Thread(target=_pump_stderr, args=(proc.stderr,), daemon=True)
        err_thread.start()

        try:
            step("1/6 initialize handshake")
            init_resp = send_yaml_msg(proc, {"id": 1, "op": "initialize"})
            assert init_resp["ok"] is True, init_resp
            assert init_resp["result"]["server"] == "moirai"
            assert init_resp["result"]["wire_format"] == "yaml"

            step("2/6 register lolth@shiro, then bump with lolth@kuro")
            reg_shiro = send_yaml_msg(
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
            assert reg_shiro["ok"] is True, reg_shiro
            shiro_epoch = reg_shiro["result"]["lease_epoch"]

            reg_kuro = send_yaml_msg(
                proc,
                {
                    "id": 3,
                    "op": "register_domain",
                    "params": {
                        "domain_id": "ds0p",
                        "manager_host": "kuro",
                        "client_id": "lolth@kuro",
                        "client_mode": "persistent",
                        "polarity": "hybrid_pressure",
                        "interval_sec": 28800,
                        "min_cooldown_sec": 7200,
                        "preempt_absorbs_next": True,
                        "pressure_trigger": 0.75,
                    },
                },
            )
            assert reg_kuro["ok"] is True, reg_kuro
            assert reg_kuro["result"]["bumped_client"] == "lolth@shiro"
            kuro_epoch = reg_kuro["result"]["lease_epoch"]
            assert kuro_epoch > shiro_epoch

            step("3/6 verify stale lease_epoch is rejected")
            stale = send_yaml_msg(
                proc,
                {
                    "id": 4,
                    "op": "report_telemetry",
                    "params": {
                        "domain_id": "ds0p",
                        "lease_epoch": shiro_epoch,
                        "telemetry": {"pressure_score": 0.99, "inventory_ready": 2},
                        "flags": [],
                    },
                },
            )
            assert stale["ok"] is False, stale

            step("4/6 report high-pressure telemetry")
            tel = send_yaml_msg(
                proc,
                {
                    "id": 5,
                    "op": "report_telemetry",
                    "params": {
                        "domain_id": "ds0p",
                        "lease_epoch": kuro_epoch,
                        "telemetry": {
                            "pressure_score": 0.88,
                            "inventory_ready": 5,
                            "sub_metrics": {"bs_ready": 3, "ma_ready": 2},
                        },
                        "flags": [
                            {
                                "code": "PRESSURE_SPIKE",
                                "severity": "warn",
                                "context_slice": "kuma:test_batch",
                            }
                        ],
                    },
                },
            )
            assert tel["ok"] is True, tel

            step("5/6 pull_mandate -> verify EXECUTE_PREEMPT and active-mandate reuse")
            m1 = send_yaml_msg(
                proc,
                {
                    "id": 6,
                    "op": "pull_mandate",
                    "params": {"domain_id": "ds0p", "lease_epoch": kuro_epoch},
                },
            )
            assert m1["ok"] is True, m1
            assert m1["result"]["directive"] == "EXECUTE_PREEMPT"
            mandate_id = m1["result"]["mandate_id"]

            m2 = send_yaml_msg(
                proc,
                {
                    "id": 7,
                    "op": "pull_mandate",
                    "params": {"domain_id": "ds0p", "lease_epoch": kuro_epoch},
                },
            )
            assert m2["ok"] is True, m2
            assert m2["result"]["mandate_id"] == mandate_id
            assert m2["result"].get("reused_active") is True

            step("6/6 fulfill mandate and verify YAML state snapshot")
            done = send_yaml_msg(
                proc,
                {
                    "id": 8,
                    "op": "report_telemetry",
                    "params": {
                        "domain_id": "ds0p",
                        "lease_epoch": kuro_epoch,
                        "mandate_receipt": {
                            "mandate_id": mandate_id,
                            "status": "fulfilled",
                            "artifact_ref": "3_sample_bs.json",
                        },
                        "telemetry": {"pressure_score": 0.30, "inventory_ready": 4},
                        "flags": [],
                    },
                },
            )
            assert done["ok"] is True, done

            snap_path = tmp_path / "moirai" / "state" / "ds0p_state.yml"
            snap = yaml.safe_load(snap_path.read_text(encoding="utf-8"))
            assert snap["active_mandate"] is None
            assert snap["recent_receipts"][0]["mandate_id"] == mandate_id
            step("PASS: YAML-native moirai stdio test harness succeeded.")
        finally:
            if proc.stdin:
                proc.stdin.close()
            proc.terminate()
            proc.wait(timeout=5)
            err_thread.join(timeout=1)


if __name__ == "__main__":
    main()