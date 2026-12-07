from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import yaml

FRAME_END = "===MOIRAI_YAML_END==="


def send_yaml(proc: subprocess.Popen[str], payload: dict) -> dict:
    assert proc.stdin is not None and proc.stdout is not None
    raw = yaml.safe_dump(payload, sort_keys=False).rstrip()
    proc.stdin.write(f"{raw}\n{FRAME_END}\n")
    proc.stdin.flush()

    lines: list[str] = []
    while True:
        line = proc.stdout.readline()
        if line == "":
            stderr_tail = proc.stderr.read() if proc.stderr else ""
            raise RuntimeError(f"Unexpected EOF from moirai_mcp.py.\nstderr:\n{stderr_tail}")
        if line.rstrip("\r\n") == FRAME_END:
            break
        lines.append(line)

    resp = yaml.safe_load("".join(lines))
    assert isinstance(resp, dict), f"Expected dict response, got {type(resp)}"
    return resp


def main() -> None:
    repo_root = Path(__file__).resolve().parent.parent
    server_path = repo_root / "moirai_mcp.py"
    server_script = server_path
    if not server_script.is_file():
        server_script = Path(__file__).resolve().with_name("moirai_mcp.py")

    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        data_bin = tmp_path / "data"
        bank_bin = tmp_path / "bank"
        lolth_bin = tmp_path / "lolth"
        data_bin.mkdir()
        bank_bin.mkdir()
        lolth_bin.mkdir()

        # Minimal hosts.yml so resolve_base_dir / load_host_profile succeeds in isolation
        hosts_file = tmp_path / "hosts.yml"
        hosts_file.write_text(
            yaml.safe_dump(
                {
                    "default_target": "shiro",
                    "targets": {
                        "shiro": {
                            "lolth_bin": str(lolth_bin),
                            "data_bin": str(data_bin),
                            "bank_bin": str(bank_bin),
                        }
                    },
                },
                sort_keys=False,
            ),
            encoding="utf-8",
        )

        env = {**os.environ, "MOIRAI_HOST": "shiro"}
        proc = subprocess.Popen(
            [sys.executable, str(server_path), "--host", "shiro", "--hosts-file", str(hosts_file)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )

        try:
            init_resp = send_yaml(proc, {"id": 1, "op": "initialize"})
            assert init_resp["ok"] is True, init_resp
            assert "get_snapshot" in init_resp["result"]["tools"]
            assert "list_snapshots" in init_resp["result"]["tools"]

            # Register with a short lease_ttl_sec (1s) so we can exercise expiry
            reg_resp = send_yaml(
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
                        "pressure_trigger": 0.75,
                        "lease_ttl_sec": 1,
                    },
                },
            )
            assert reg_resp["ok"] is True, reg_resp
            epoch = reg_resp["result"]["lease_epoch"]

            # 1) Exercise get_snapshot while lease is active
            snap_resp = send_yaml(
                proc,
                {
                    "id": 3,
                    "op": "get_snapshot",
                    "params": {"domain_id": "ds0p", "lease_epoch": epoch},
                },
            )
            assert snap_resp["ok"] is True, snap_resp
            assert snap_resp["result"]["domain_id"] == "ds0p"
            assert snap_resp["result"]["snapshot"]["domain_id"] == "ds0p"

            # 2) Exercise list_snapshots
            list_resp = send_yaml(proc, {"id": 4, "op": "list_snapshots", "params": {}})
            assert list_resp["ok"] is True, list_resp
            domains_listed = [s["domain_id"] for s in list_resp["result"]["snapshots"]]
            assert "ds0p" in domains_listed, domains_listed

            # 3) Wait past lease_ttl_sec and verify expired lease is rejected
            time.sleep(1.15)
            expired_resp = send_yaml(
                proc,
                {
                    "id": 5,
                    "op": "get_snapshot",
                    "params": {"domain_id": "ds0p", "lease_epoch": epoch},
                },
            )
            assert expired_resp["ok"] is False, expired_resp
            assert "Expired lease_epoch" in expired_resp["error"], expired_resp

            print("PASS: get_snapshot, list_snapshots, and lease expiry verified.")
        finally:
            if proc.stdin:
                proc.stdin.close()
            proc.terminate()
            proc.wait(timeout=5)
            if proc.stderr:
                proc.stderr.close()


if __name__ == "__main__":
    main()