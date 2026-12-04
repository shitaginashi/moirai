from __future__ import annotations

import argparse
import logging
import os
import sqlite3
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import yaml

from snapshot import utc_now_iso, write_domain_snapshot

logging.basicConfig(
    stream=sys.stderr,
    level=logging.INFO,
    format="%(asctime)s [moirai] %(levelname)s %(message)s",
)
log = logging.getLogger("moirai")

import time
from contextlib import contextmanager


@contextmanager
def logged_step(op_name: str, domain_id: str | None = None, heartbeat_sec: float = 2.0):
    t0 = time.monotonic()
    target = f" domain={domain_id}" if domain_id else ""
    log.info("START op=%s%s", op_name, target)
    last_hb = t0
    try:
        yield lambda detail="": (
            log.info(
                "HB op=%s%s elapsed_ms=%d %s",
                op_name,
                target,
                int((time.monotonic() - t0) * 1000),
                detail,
            )
            if (time.monotonic() - last_hb) >= heartbeat_sec
            else None
        )
    finally:
        elapsed_ms = int((time.monotonic() - t0) * 1000)
        log.info("DONE op=%s%s elapsed_ms=%d", op_name, target, elapsed_ms)

FRAME_END = "===MOIRAI_YAML_END==="


def parse_iso(ts: str | None) -> datetime | None:
    if not ts:
        return None
    return datetime.fromisoformat(ts.replace("Z", "+00:00"))


def resolve_base_dir(argv: list[str] | None = None) -> Path:
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--data-root", type=Path, default=None)
    parser.add_argument("--base-dir", type=Path, default=None)
    known, _ = parser.parse_known_args(argv)

    if known.base_dir is not None:
        return known.base_dir
    if known.data_root is not None:
        return known.data_root / "moirai"

    env_base = os.environ.get("MOIRAI_BASE_DIR")
    if env_base:
        return Path(env_base)

    env_root = os.environ.get("MOIRAI_DATA_ROOT")
    if env_root:
        return Path(env_root) / "moirai"

    raise RuntimeError(
        "Missing path variable: set MOIRAI_DATA_ROOT or MOIRAI_BASE_DIR (or pass --data-root / --base-dir)."
    )


class MoiraiGovernor:
    def __init__(self, db_path: Path, schema_path: Path, state_dir: Path) -> None:
        self.db_path = db_path
        self.state_dir = state_dir
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(self.db_path), isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        with schema_path.open("r", encoding="utf-8") as f:
            self.conn.executescript(f.read())

    def _assert_lease(self, dom: sqlite3.Row, args: dict[str, Any]) -> None:
        provided_epoch = args.get("lease_epoch")
        active_epoch = int(dom["lease_epoch"] or 0)
        if provided_epoch is not None and int(provided_epoch) != active_epoch:
            raise PermissionError(
                f"Stale lease_epoch {provided_epoch} for domain '{dom['domain_id']}' "
                f"(active={active_epoch}, holder={dom['active_client_id']})"
            )

    def _expire_stale_mandates(self, domain_id: str, now_dt: datetime, now_iso: str) -> None:
        rows = self.conn.execute(
            """
            SELECT mandate_id, expires_at FROM mandates
            WHERE domain_id = ? AND status = 'issued'
            """,
            (domain_id,),
        ).fetchall()
        for r in rows:
            exp = parse_iso(r["expires_at"])
            if exp is not None and now_dt >= exp:
                self.conn.execute(
                    """
                    UPDATE mandates SET status = 'expired', resolved_at = ?
                    WHERE mandate_id = ?
                    """,
                    (now_iso, r["mandate_id"]),
                )

    def register_domain(self, args: dict[str, Any]) -> dict[str, Any]:
        now_dt = datetime.now(timezone.utc)
        now_iso = now_dt.isoformat()
        domain_id = args["domain_id"]
        client_id = args.get("client_id") or f"lolth@{args['manager_host']}"
        client_mode = args.get("client_mode", "persistent")
        interval_sec = args.get("interval_sec")
        next_due = (
            (now_dt + timedelta(seconds=int(interval_sec))).isoformat()
            if interval_sec
            else None
        )

        with self.conn:
            existing = self.conn.execute(
                "SELECT registry_rev, next_due_at, active_client_id, lease_epoch FROM domains WHERE domain_id = ?",
                (domain_id,),
            ).fetchone()

            rev = (int(existing["registry_rev"]) + 1) if existing else 1
            prev_epoch = int(existing["lease_epoch"]) if existing else 0
            next_epoch = prev_epoch + 1
            prev_client = existing["active_client_id"] if existing else None
            bumped_client = prev_client if (prev_client and prev_client != client_id) else None

            resolved_due = (
                existing["next_due_at"]
                if existing and existing["next_due_at"]
                else next_due
            )

            self.conn.execute(
                """
                INSERT INTO domains (
                    domain_id, manager_host, active_client_id, client_mode, lease_epoch,
                    polarity, interval_sec, min_cooldown_sec, preempt_absorbs_next,
                    pressure_trigger, next_due_at, registry_rev, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(domain_id) DO UPDATE SET
                    manager_host = excluded.manager_host,
                    active_client_id = excluded.active_client_id,
                    client_mode = excluded.client_mode,
                    lease_epoch = excluded.lease_epoch,
                    polarity = excluded.polarity,
                    interval_sec = excluded.interval_sec,
                    min_cooldown_sec = excluded.min_cooldown_sec,
                    preempt_absorbs_next = excluded.preempt_absorbs_next,
                    pressure_trigger = excluded.pressure_trigger,
                    next_due_at = COALESCE(domains.next_due_at, excluded.next_due_at),
                    registry_rev = excluded.registry_rev,
                    updated_at = excluded.updated_at
                """,
                (
                    domain_id,
                    args["manager_host"],
                    client_id,
                    client_mode,
                    next_epoch,
                    args["polarity"],
                    interval_sec,
                    int(args.get("min_cooldown_sec", 0)),
                    1 if args.get("preempt_absorbs_next", True) else 0,
                    args.get("pressure_trigger"),
                    resolved_due,
                    rev,
                    now_iso,
                ),
            )

            if bumped_client:
                self.conn.execute(
                    """
                    UPDATE mandates
                    SET status = 'aborted', resolved_at = ?
                    WHERE domain_id = ? AND status = 'issued' AND lease_epoch < ?
                    """,
                    (now_iso, domain_id, next_epoch),
                )

        write_domain_snapshot(self.conn, domain_id, self.state_dir)
        return {
            "registered": True,
            "domain_id": domain_id,
            "client_id": client_id,
            "lease_epoch": next_epoch,
            "bumped_client": bumped_client,
            "registry_rev": rev,
        }

    def report_telemetry(self, args: dict[str, Any]) -> dict[str, Any]:
        domain_id = args["domain_id"]
        now_iso = args.get("timestamp") or utc_now_iso()
        telem = args.get("telemetry") or {}
        receipt = args.get("mandate_receipt")
        flags = args.get("flags") or []

        pressure = float(telem.get("pressure_score", 0.0))
        inventory = int(telem.get("inventory_ready", 0))
        cooldown_until = telem.get("cooldown_until")
        ledger_hash = telem.get("ledger_hash")

        with self.conn:
            dom = self.conn.execute(
                "SELECT * FROM domains WHERE domain_id = ?",
                (domain_id,),
            ).fetchone()
            if dom is None:
                raise ValueError(f"Unregistered domain_id: {domain_id}")

            self._assert_lease(dom, args)

            if receipt and receipt.get("mandate_id"):
                self.conn.execute(
                    """
                    UPDATE mandates
                    SET status = ?, resolved_at = ?, artifact_ref = ?
                    WHERE mandate_id = ? AND domain_id = ?
                    """,
                    (
                        receipt["status"],
                        now_iso,
                        receipt.get("artifact_ref"),
                        receipt["mandate_id"],
                        domain_id,
                    ),
                )

            for flg in flags:
                self.conn.execute(
                    """
                    INSERT INTO flags (domain_id, code, severity, context_slice, raised_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        domain_id,
                        flg["code"],
                        flg.get("severity", "info"),
                        flg.get("context_slice", ""),
                        now_iso,
                    ),
                )

            has_block_flag = any(f.get("severity") == "block" for f in flags)
            has_discretion = any(f.get("code") == "NEEDS_DISCRETION" for f in flags)
            next_status = (
                "blocked"
                if has_block_flag
                else ("discretion_pending" if has_discretion else "active")
            )
            next_rev = int(dom["registry_rev"]) + 1

            self.conn.execute(
                """
                UPDATE domains
                SET last_pressure_score = ?,
                    last_inventory_ready = ?,
                    cooldown_until = COALESCE(?, cooldown_until),
                    last_ledger_hash = COALESCE(?, last_ledger_hash),
                    status = ?,
                    registry_rev = ?,
                    updated_at = ?
                WHERE domain_id = ?
                """,
                (
                    pressure,
                    inventory,
                    cooldown_until,
                    ledger_hash,
                    next_status,
                    next_rev,
                    now_iso,
                    domain_id,
                ),
            )

            self.conn.execute(
                """
                INSERT INTO telemetry_events (
                    domain_id, recorded_at, pressure_score, inventory_ready,
                    cooldown_until, mandate_id, mandate_status, raw_metrics_yaml
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    domain_id,
                    now_iso,
                    pressure,
                    inventory,
                    cooldown_until,
                    receipt.get("mandate_id") if receipt else None,
                    receipt.get("status") if receipt else None,
                    yaml.safe_dump(telem.get("sub_metrics") or {}, sort_keys=False),
                ),
            )

        write_domain_snapshot(self.conn, domain_id, self.state_dir)
        return {"accepted": True, "registry_rev": next_rev}

    def pull_mandate(self, args: dict[str, Any]) -> dict[str, Any]:
        domain_id = args["domain_id"]
        now_dt = datetime.now(timezone.utc)
        now_iso = now_dt.isoformat()
        ttl_sec = int(args.get("ttl_sec", 900))

        with self.conn:
            dom = self.conn.execute(
                "SELECT * FROM domains WHERE domain_id = ?",
                (domain_id,),
            ).fetchone()
            if dom is None:
                raise ValueError(f"Unregistered domain_id: {domain_id}")

            self._assert_lease(dom, args)
            self._expire_stale_mandates(domain_id, now_dt, now_iso)

            lease_epoch = int(dom["lease_epoch"] or 0)

            existing_issued = self.conn.execute(
                """
                SELECT mandate_id, directive, expires_at FROM mandates
                WHERE domain_id = ? AND status = 'issued' AND lease_epoch = ?
                ORDER BY issued_at DESC LIMIT 1
                """,
                (domain_id, lease_epoch),
            ).fetchone()
            if existing_issued:
                return {
                    "directive": existing_issued["directive"],
                    "mandate_id": existing_issued["mandate_id"],
                    "lease_epoch": lease_epoch,
                    "ttl_sec": ttl_sec,
                    "next_due_at": dom["next_due_at"] or now_iso,
                    "reused_active": True,
                }

            if dom["status"] in ("paused", "blocked"):
                return {
                    "directive": "HOLD",
                    "mandate_id": None,
                    "lease_epoch": lease_epoch,
                    "ttl_sec": 60,
                    "next_due_at": dom["next_due_at"] or now_iso,
                    "reason": f"domain_status_{dom['status']}",
                }

            open_discretion = self.conn.execute(
                """
                SELECT flag_id, code, context_slice FROM flags
                WHERE domain_id = ? AND code = 'NEEDS_DISCRETION' AND cleared_at IS NULL
                ORDER BY raised_at ASC LIMIT 1
                """,
                (domain_id,),
            ).fetchone()

            if open_discretion:
                mandate_id = f"mnd_{uuid.uuid4().hex[:12]}"
                expires_at = (now_dt + timedelta(seconds=ttl_sec)).isoformat()
                self.conn.execute(
                    """
                    INSERT INTO mandates (mandate_id, domain_id, lease_epoch, directive, status, issued_at, expires_at)
                    VALUES (?, ?, ?, 'SPAWN_AGENT', 'issued', ?, ?)
                    """,
                    (mandate_id, domain_id, lease_epoch, now_iso, expires_at),
                )
                self.conn.execute(
                    "UPDATE domains SET status = 'discretion_pending', updated_at = ? WHERE domain_id = ?",
                    (now_iso, domain_id),
                )
                write_domain_snapshot(self.conn, domain_id, self.state_dir)
                return {
                    "directive": "SPAWN_AGENT",
                    "mandate_id": mandate_id,
                    "lease_epoch": lease_epoch,
                    "ttl_sec": ttl_sec,
                    "next_due_at": dom["next_due_at"] or now_iso,
                    "target_flag": open_discretion["code"],
                    "context_slice": open_discretion["context_slice"],
                }

            cd_dt = parse_iso(dom["cooldown_until"])
            in_cooldown = cd_dt is not None and now_dt < cd_dt

            trigger = dom["pressure_trigger"]
            pressure = float(dom["last_pressure_score"])
            pressure_hit = (
                dom["polarity"] == "hybrid_pressure"
                and trigger is not None
                and pressure >= float(trigger)
                and not in_cooldown
            )

            due_dt = parse_iso(dom["next_due_at"])
            due_hit = due_dt is not None and now_dt >= due_dt and not in_cooldown

            interval_sec = int(dom["interval_sec"] or 28800)
            cooldown_sec = int(dom["min_cooldown_sec"] or 0)
            new_cooldown = (now_dt + timedelta(seconds=cooldown_sec)).isoformat() if cooldown_sec else None

            if pressure_hit:
                directive = "EXECUTE_PREEMPT"
                next_due = (
                    (now_dt + timedelta(seconds=interval_sec * 2)).isoformat()
                    if dom["preempt_absorbs_next"]
                    else (now_dt + timedelta(seconds=interval_sec)).isoformat()
                )
            elif due_hit:
                directive = "EXECUTE_EVERGREEN"
                next_due = (now_dt + timedelta(seconds=interval_sec)).isoformat()
            else:
                return {
                    "directive": "HOLD",
                    "mandate_id": None,
                    "lease_epoch": lease_epoch,
                    "ttl_sec": 60,
                    "next_due_at": dom["next_due_at"] or now_iso,
                }

            mandate_id = f"mnd_{uuid.uuid4().hex[:12]}"
            expires_at = (now_dt + timedelta(seconds=ttl_sec)).isoformat()
            self.conn.execute(
                """
                INSERT INTO mandates (mandate_id, domain_id, lease_epoch, directive, status, issued_at, expires_at)
                VALUES (?, ?, ?, ?, 'issued', ?, ?)
                """,
                (mandate_id, domain_id, lease_epoch, directive, now_iso, expires_at),
            )
            self.conn.execute(
                """
                UPDATE domains
                SET next_due_at = ?,
                    cooldown_until = COALESCE(?, cooldown_until),
                    registry_rev = registry_rev + 1,
                    updated_at = ?
                WHERE domain_id = ?
                """,
                (next_due, new_cooldown, now_iso, domain_id),
            )

        write_domain_snapshot(self.conn, domain_id, self.state_dir)
        return {
            "directive": directive,
            "mandate_id": mandate_id,
            "lease_epoch": lease_epoch,
            "ttl_sec": ttl_sec,
            "next_due_at": next_due,
        }


def _emit_yaml_frame(payload: dict[str, Any]) -> None:
    doc = yaml.safe_dump(payload, sort_keys=False).rstrip()
    sys.stdout.write(f"{doc}\n{FRAME_END}\n")
    sys.stdout.flush()


def serve_stdio(governor: MoiraiGovernor) -> None:
    buf: list[str] = []
    for raw_line in sys.stdin:
        stripped = raw_line.rstrip("\r\n")
        if stripped != FRAME_END:
            buf.append(raw_line)
            continue

        raw_yaml = "".join(buf).strip()
        buf.clear()
        if not raw_yaml:
            continue

        try:
            msg = yaml.safe_load(raw_yaml) or {}
            if not isinstance(msg, dict):
                raise ValueError("Top-level YAML message must be a mapping")
        except Exception as exc:
            log.warning("Invalid YAML frame: %s", exc)
            continue

        msg_id = msg.get("id")
        op = msg.get("op") or msg.get("method")
        params = msg.get("params") or msg.get("arguments") or {}

        if msg_id is None:
            continue

        try:
            if op == "initialize":
                reply = {
                    "id": msg_id,
                    "ok": True,
                    "result": {
                        "server": "moirai",
                        "version": "0.2.0-yaml",
                        "wire_format": "yaml",
                        "tools": ["register_domain", "report_telemetry", "pull_mandate"],
                    },
                }
            elif op in ("register_domain", "report_telemetry", "pull_mandate"):
                handler = getattr(governor, op)
                out = handler(params)
                reply = {"id": msg_id, "ok": True, "result": out}
            else:
                raise ValueError(f"Unsupported op: {op}")
        except (PermissionError, ValueError) as exc:
            log.warning("Rejected op=%s: %s", op, exc)
            reply = {"id": msg_id, "ok": False, "error": str(exc)}
        except Exception as exc:
            log.exception("Error handling op=%s", op)
            reply = {"id": msg_id, "ok": False, "error": str(exc)}

        _emit_yaml_frame(reply)


if __name__ == "__main__":
    base = resolve_base_dir(sys.argv[1:])
    gov = MoiraiGovernor(
        db_path=base / "registry.db",
        schema_path=Path(__file__).with_name("registry.sql"),
        state_dir=base / "state",
    )
    serve_stdio(gov)