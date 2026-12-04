from __future__ import annotations

import os
import socket
from pathlib import Path
from typing import Any

import yaml


def load_host_profile(
    host_name: str | None = None,
    hosts_file: Path | None = None,
) -> dict[str, Any]:
    cfg_path = hosts_file or Path(__file__).resolve().with_name("hosts.yml")
    if not cfg_path.is_file():
        raise FileNotFoundError(f"Missing hosts.yml at {cfg_path}")

    raw = yaml.safe_load(cfg_path.read_text(encoding="utf-8")) or {}
    if not isinstance(raw, dict):
        raise ValueError(f"Invalid hosts.yml structure at {cfg_path}")

    targets = raw.get("targets")
    if not isinstance(targets, dict) or not targets:
        raise ValueError(f"Missing or empty 'targets' map in {cfg_path}")

    target = (
        host_name
        or os.environ.get("MOIRAI_HOST")
        or raw.get("default_target")
        or socket.gethostname()
    )
    if target not in targets:
        raise KeyError(
            f"Target '{target}' not found in {cfg_path} (available targets: {list(targets)})"
        )

    profile = dict(targets[target] or {})
    profile["host_name"] = target
    profile["default_target"] = raw.get("default_target")
    for key in ("lolth_bin", "data_bin", "bank_bin"):
        if not profile.get(key):
            raise ValueError(
                f"Target '{target}' in {cfg_path} missing required path '{key}'"
            )
    return profile