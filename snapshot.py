from __future__ import annotations

import os
import sqlite3
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def atomic_write_yaml(target_path: Path, payload: dict[str, Any]) -> None:
    target_path.parent.mkdir(parents=True, exist_ok=True)
    serialized = yaml.safe_dump(payload, sort_keys=False)

    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{target_path.name}.",
        suffix=".tmp",
        dir=str(target_path.parent),
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(serialized)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, target_path)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise


def write_domain_snapshot(conn: sqlite3.Connection, domain_id: str, state_dir: Path) -> Path:
    conn.row_factory = sqlite3.Row
    dom = conn.execute(
        "SELECT * FROM domains WHERE domain_id = ?",
        (domain_id,),
    ).fetchone()
    if dom is None:
        raise KeyError(f"Unknown domain_id: {domain_id}")

    active_mandate = conn.execute(
        """
        SELECT mandate_id, directive, status, issued_at, expires_at
        FROM mandates
        WHERE domain_id = ? AND status = 'issued'
        ORDER BY issued_at DESC
        LIMIT 1
        """,
        (domain_id,),
    ).fetchone()

    open_flags = conn.execute(
        """
        SELECT flag_id, code, severity, context_slice, raised_at
        FROM flags
        WHERE domain_id = ? AND cleared_at IS NULL
        ORDER BY raised_at DESC
        """,
        (domain_id,),
    ).fetchall()

    recent_receipts = conn.execute(
        """
        SELECT mandate_id, directive, status, artifact_ref, resolved_at
        FROM mandates
        WHERE domain_id = ? AND status IN ('fulfilled', 'aborted', 'blocked', 'expired')
        ORDER BY resolved_at DESC
        LIMIT 15
        """,
        (domain_id,),
    ).fetchall()

    snapshot = {
        "domain_id": dom["domain_id"],
        "manager_host": dom["manager_host"],
        "polarity": dom["polarity"],
        "registry_rev": dom["registry_rev"],
        "updated_at": utc_now_iso(),
        "status": dom["status"],
        "schedule_state": {
            "next_due_at": dom["next_due_at"],
            "cooldown_until": dom["cooldown_until"],
            "preempt_absorbs_next": bool(dom["preempt_absorbs_next"]),
        },
        "telemetry": {
            "pressure_score": dom["last_pressure_score"],
            "inventory_ready": dom["last_inventory_ready"],
            "last_ledger_hash": dom["last_ledger_hash"],
        },
        "active_mandate": dict(active_mandate) if active_mandate else None,
        "flags": [dict(row) for row in open_flags],
        "recent_receipts": [dict(row) for row in recent_receipts],
    }

    out_path = state_dir / f"{domain_id}_state.yml"
    atomic_write_yaml(out_path, snapshot)
    return out_path