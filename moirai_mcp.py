from __future__ import annotations

import argparse
import logging
import sqlite3
import sys
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import yaml

from hosts_config import load_host_profile
from snapshot import utc_now_iso, write_domain_snapshot

logging.basicConfig(
    stream=sys.stderr,
    level=logging.INFO,
    format="%(asctime)s [moirai] %(levelname)s %(message)s",
)
log = logging.getLogger("moirai")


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
VALID_RECEIPT_STATUSES = {"fulfilled", "aborted", "blocked"}


def parse_iso(ts: str | None) -> datetime | None:
    if not ts:
        return None
    return datetime.fromisoformat(ts.replace("Z", "+00:00"))


def resolve_base_dir(argv: list[str] | None = None) -> tuple[Path, dict[str, Any]]:
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--host", type=str, default=None)
    parser.add_argument("--hosts-file", type=Path, default=None)
    parser.add_argument("--data-root", type=Path, default=None)
    known, _ = parser.parse_known_args(argv)

    cfg_path = known.hosts_file or Path(__file__).resolve().with_name("hosts.yml")
    if not cfg_path.is_file():
        raise FileNotFoundError(f"Required hosts.yml not found at {cfg_path}")

    raw_cfg = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
    if not isinstance(raw_cfg, dict) or not isinstance(raw_cfg.get("targets"), dict):
        raise ValueError(f"Invalid hosts.yml at {cfg_path}: expected top-level 'targets' mapping")

    profile = load_host_profile(host_name=known.host, hosts_file=cfg_path)
    if not isinstance(profile, dict):
        raise ValueError(f"Invalid host profile resolved from {cfg_path}")

    for req_key in ("data_bin", "bank_bin", "lolth_bin"):
        if not profile.get(req_key):
            raise ValueError(f"Host profile '{profile.get('host_name')}' missing required '{req_key}'")

    data_root = known.data_root if known.data_root is not None else Path(profile["data_bin"])
    return data_root / "moirai", profile


class MoiraiGovernor:
    def __init__(self, db_path: Path, schema_path: Path, state_dir: Path) -> None:
        self.db_path = db_path
        self.state_dir = state_dir
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(self.db_path), isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        with schema_path.open("r", encoding="utf-8") as f:
            self.conn.executescript(f.read())
        self._ensure_schema_migrations()

    @contextmanager
    def _tx(self):
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            yield
            self.conn.execute("COMMIT")
        except Exception:
            try:
                self.conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise

    def _ensure_schema_migrations(self) -> None:
        with self._tx():
            domain_cols = {
                row["name"]
                for row in self.conn.execute("PRAGMA table_info(domains)").fetchall()
            }
            if domain_cols and "lease_expires_at" not in domain_cols:
                self.conn.execute("ALTER TABLE domains ADD COLUMN lease_expires_at TEXT")

            flag_cols = {
                row["name"]
                for row in self.conn.execute("PRAGMA table_info(flags)").fetchall()
            }
            if flag_cols and "resolution" not in flag_cols:
                self.conn.execute("ALTER TABLE flags ADD COLUMN resolution TEXT")

    def _assert_lease(self, dom: sqlite3.Row, args: dict[str, Any], now_dt: datetime) -> int:
        if "lease_epoch" not in args or args.get("lease_epoch") is None:
            raise PermissionError(
                f"Missing required lease_epoch for domain '{dom['domain_id']}' "
                f"(active={int(dom['lease_epoch'] or 0)}, holder={dom['active_client_id']})"
            )
        provided_epoch = int(args["lease_epoch"])
        active_epoch = int(dom["lease_epoch"] or 0)
        if provided_epoch != active_epoch:
            raise PermissionError(
                f"Stale lease_epoch {provided_epoch} for domain '{dom['domain_id']}' "
                f"(active={active_epoch}, holder={dom['active_client_id']})"
            )
        lease_exp = parse_iso(dom["lease_expires_at"])
        if lease_exp is not None and now_dt >= lease_exp:
            raise PermissionError(
                f"Expired lease_epoch {active_epoch} for domain '{dom['domain_id']}' "
                f"(expired_at={dom['lease_expires_at']}, holder={dom['active_client_id']})"
            )
        return provided_epoch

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
                    WHERE mandate_id = ? AND status = 'issued'
                    """,
                    (now_iso, r["mandate_id"]),
                )

    def _recompute_domain_status(self, domain_id: str, now_iso: str) -> str:
        dom = self.conn.execute(
            "SELECT status FROM domains WHERE domain_id = ?",
            (domain_id,),
        ).fetchone()
        if dom is None:
            raise ValueError(f"Unregistered domain_id: {domain_id}")

        if dom["status"] == "paused":
            return "paused"

        active_flags = self.conn.execute(
            """
            SELECT code, severity FROM flags
            WHERE domain_id = ? AND cleared_at IS NULL
            """,
            (domain_id,),
        ).fetchall()

        has_block = any(f["severity"] == "block" for f in active_flags)
        has_discretion = any(f["code"] == "NEEDS_DISCRETION" for f in active_flags)
        next_status = (
            "blocked"
            if has_block
            else ("discretion_pending" if has_discretion else "active")
        )
        self.conn.execute(
            "UPDATE domains SET status = ?, updated_at = ? WHERE domain_id = ?",
            (next_status, now_iso, domain_id),
        )
        return next_status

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

        lease_ttl_sec = int(args.get("lease_ttl_sec", 900))
        force_bump = bool(args.get("force_bump", False))
        lease_expires_at = (now_dt + timedelta(seconds=lease_ttl_sec)).isoformat()

        with self._tx():
            existing = self.conn.execute(
                """
                SELECT registry_rev, next_due_at, active_client_id, manager_host,
                       lease_epoch, lease_expires_at
                FROM domains WHERE domain_id = ?
                """,
                (domain_id,),
            ).fetchone()

            same_holder = (
                existing is not None
                and existing["active_client_id"] == client_id
                and existing["manager_host"] == args["manager_host"]
            )

            rev = (int(existing["registry_rev"]) + 1) if existing else 1
            if existing and same_holder and not force_bump:
                next_epoch = int(existing["lease_epoch"] or 1)
                bumped_client = None
                reattached = True
            else:
                prev_epoch = int(existing["lease_epoch"]) if existing else 0
                next_epoch = prev_epoch + 1
                prev_client = existing["active_client_id"] if existing else None
                bumped_client = prev_client if (prev_client and prev_client != client_id) else None
                reattached = False

            resolved_due = (
                existing["next_due_at"]
                if existing and existing["next_due_at"]
                else next_due
            )

            self.conn.execute(
                """
                INSERT INTO domains (
                    domain_id, manager_host, active_client_id, client_mode,
                    lease_epoch, lease_expires_at, polarity, interval_sec,
                    min_cooldown_sec, preempt_absorbs_next, pressure_trigger,
                    next_due_at, registry_rev, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(domain_id) DO UPDATE SET
                    manager_host = excluded.manager_host,
                    active_client_id = excluded.active_client_id,
                    client_mode = excluded.client_mode,
                    lease_epoch = excluded.lease_epoch,
                    lease_expires_at = excluded.lease_expires_at,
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
                    lease_expires_at,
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
            "lease_expires_at": lease_expires_at,
            "reattached": reattached,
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

        with self._tx():
            dom = self.conn.execute(
                "SELECT * FROM domains WHERE domain_id = ?",
                (domain_id,),
            ).fetchone()
            if dom is None:
                raise ValueError(f"Unregistered domain_id: {domain_id}")

            now_dt = parse_iso(now_iso) or datetime.now(timezone.utc)
            lease_epoch = self._assert_lease(dom, args, now_dt)

            if receipt:
                mandate_id = receipt.get("mandate_id")
                receipt_status = receipt.get("status")
                if not mandate_id:
                    raise ValueError("mandate_receipt missing required mandate_id")
                if receipt_status not in VALID_RECEIPT_STATUSES:
                    raise ValueError(f"Invalid mandate_receipt status: {receipt_status}")

                mnd = self.conn.execute(
                    "SELECT * FROM mandates WHERE mandate_id = ?",
                    (mandate_id,),
                ).fetchone()
                if mnd is None:
                    raise ValueError(f"Unknown mandate_id in receipt: {mandate_id}")
                if mnd["domain_id"] != domain_id:
                    raise PermissionError(
                        f"Mandate '{mandate_id}' belongs to domain '{mnd['domain_id']}', not '{domain_id}'"
                    )
                if int(mnd["lease_epoch"] or 0) != lease_epoch:
                    raise PermissionError(
                        f"Mandate '{mandate_id}' lease_epoch {mnd['lease_epoch']} "
                        f"does not match active lease_epoch {lease_epoch}"
                    )
                if mnd["status"] != "issued":
                    raise ValueError(
                        f"Mandate '{mandate_id}' is in status '{mnd['status']}', expected 'issued'"
                    )

                updated = self.conn.execute(
                    """
                    UPDATE mandates
                    SET status = ?, resolved_at = ?, artifact_ref = ?
                    WHERE mandate_id = ? AND domain_id = ? AND lease_epoch = ? AND status = 'issued'
                    """,
                    (
                        receipt_status,
                        now_iso,
                        receipt.get("artifact_ref"),
                        mandate_id,
                        domain_id,
                        lease_epoch,
                    ),
                )
                if updated.rowcount != 1:
                    raise ValueError(f"Failed to transition mandate '{mandate_id}' from 'issued'")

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

            next_rev = int(dom["registry_rev"]) + 1
            self.conn.execute(
                """
                UPDATE domains
                SET last_pressure_score = ?,
                    last_inventory_ready = ?,
                    cooldown_until = COALESCE(?, cooldown_until),
                    last_ledger_hash = COALESCE(?, last_ledger_hash),
                    registry_rev = ?,
                    updated_at = ?
                WHERE domain_id = ?
                """,
                (
                    pressure,
                    inventory,
                    cooldown_until,
                    ledger_hash,
                    next_rev,
                    now_iso,
                    domain_id,
                ),
            )
            self._recompute_domain_status(domain_id, now_iso)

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

    def resolve_flags(self, args: dict[str, Any]) -> dict[str, Any]:
        domain_id = args["domain_id"]
        now_dt = datetime.now(timezone.utc)
        now_iso = now_dt.isoformat()
        flag_ids = args.get("flag_ids")
        code = args.get("code")
        resolution = args.get("resolution", "cleared")

        with self._tx():
            dom = self.conn.execute(
                "SELECT * FROM domains WHERE domain_id = ?",
                (domain_id,),
            ).fetchone()
            if dom is None:
                raise ValueError(f"Unregistered domain_id: {domain_id}")
            self._assert_lease(dom, args, now_dt)

            if flag_ids:
                placeholders = ",".join("?" for _ in flag_ids)
                cur = self.conn.execute(
                    f"""
                    UPDATE flags
                    SET cleared_at = ?, resolution = ?
                    WHERE domain_id = ? AND cleared_at IS NULL AND flag_id IN ({placeholders})
                    """,
                    (now_iso, resolution, domain_id, *flag_ids),
                )
            elif code:
                cur = self.conn.execute(
                    """
                    UPDATE flags
                    SET cleared_at = ?, resolution = ?
                    WHERE domain_id = ? AND cleared_at IS NULL AND code = ?
                    """,
                    (now_iso, resolution, domain_id, code),
                )
            else:
                cur = self.conn.execute(
                    """
                    UPDATE flags
                    SET cleared_at = ?, resolution = ?
                    WHERE domain_id = ? AND cleared_at IS NULL
                    """,
                    (now_iso, resolution, domain_id),
                )

            next_rev = int(dom["registry_rev"]) + 1
            self.conn.execute(
                "UPDATE domains SET registry_rev = ?, updated_at = ? WHERE domain_id = ?",
                (next_rev, now_iso, domain_id),
            )
            status = self._recompute_domain_status(domain_id, now_iso)

        write_domain_snapshot(self.conn, domain_id, self.state_dir)
        return {
            "resolved": True,
            "domain_id": domain_id,
            "cleared_count": cur.rowcount,
            "status": status,
            "registry_rev": next_rev,
        }

    def resolve_discretion(self, args: dict[str, Any]) -> dict[str, Any]:
        domain_id = args["domain_id"]
        decision = args.get("decision", "approve")
        now_dt = datetime.now(timezone.utc)
        now_iso = now_dt.isoformat()

        if decision not in ("approve", "block", "defer"):
            raise ValueError(f"Invalid discretion decision: {decision}")

        with self._tx():
            dom = self.conn.execute(
                "SELECT * FROM domains WHERE domain_id = ?",
                (domain_id,),
            ).fetchone()
            if dom is None:
                raise ValueError(f"Unregistered domain_id: {domain_id}")
            self._assert_lease(dom, args, now_dt)

            discretion_rows = self.conn.execute(
                """
                SELECT flag_id, context_slice FROM flags
                WHERE domain_id = ? AND code = 'NEEDS_DISCRETION' AND cleared_at IS NULL
                ORDER BY raised_at ASC
                """,
                (domain_id,),
            ).fetchall()

            local_indicator: dict[str, Any] = {
                "decision": decision,
                "recorded_at": now_iso,
                "open_discretion_count": len(discretion_rows),
            }

            if decision == "defer":
                defer_sec = args.get("defer_sec")
                deferred_until = (
                    (now_dt + timedelta(seconds=int(defer_sec))).isoformat()
                    if defer_sec is not None
                    else args.get("deferred_until")
                )
                self.conn.execute(
                    """
                    UPDATE flags
                    SET resolution = 'deferred'
                    WHERE domain_id = ? AND code = 'NEEDS_DISCRETION' AND cleared_at IS NULL
                    """,
                    (domain_id,),
                )
                local_indicator["deferred_until"] = deferred_until
                indicator_path = self.state_dir / f"{domain_id}_discretion_defer.yml"
                indicator_path.write_text(
                    yaml.safe_dump(
                        {
                            "domain_id": domain_id,
                            "lease_epoch": int(dom["lease_epoch"] or 0),
                            **local_indicator,
                        },
                        sort_keys=False,
                    ),
                    encoding="utf-8",
                )
                local_indicator["indicator_file"] = str(indicator_path)

            elif decision == "block":
                existing_block = self.conn.execute(
                    """
                    SELECT flag_id FROM flags
                    WHERE domain_id = ? AND severity = 'block' AND cleared_at IS NULL
                    LIMIT 1
                    """,
                    (domain_id,),
                ).fetchone()
                raised_new_block = False
                if existing_block is None:
                    context_slice = args.get("context_slice") or (
                        discretion_rows[0]["context_slice"] if discretion_rows else "resolve_discretion:block"
                    )
                    self.conn.execute(
                        """
                        INSERT INTO flags (domain_id, code, severity, context_slice, raised_at, resolution)
                        VALUES (?, 'DISCRETION_BLOCKED', 'block', ?, ?, 'raised_by_block')
                        """,
                        (domain_id, context_slice, now_iso),
                    )
                    raised_new_block = True
                self.conn.execute(
                    """
                    UPDATE mandates
                    SET status = 'blocked', resolved_at = ?
                    WHERE domain_id = ? AND status = 'issued' AND directive = 'SPAWN_AGENT'
                    """,
                    (now_iso, domain_id),
                )
                local_indicator["raised_new_block"] = raised_new_block
                local_indicator["honored_existing_block"] = existing_block is not None

            elif decision == "approve":
                cleared_cur = self.conn.execute(
                    """
                    UPDATE flags
                    SET cleared_at = ?, resolution = 'approved'
                    WHERE domain_id = ? AND code = 'NEEDS_DISCRETION' AND cleared_at IS NULL
                    """,
                    (now_iso, domain_id),
                )
                self.conn.execute(
                    """
                    UPDATE mandates
                    SET status = 'fulfilled', resolved_at = ?
                    WHERE domain_id = ? AND status = 'issued' AND directive = 'SPAWN_AGENT'
                    """,
                    (now_iso, domain_id),
                )
                next_due = dom["next_due_at"]
                if args.get("advance_due"):
                    interval_sec = int(args.get("advance_sec") or dom["interval_sec"] or 28800)
                    next_due = (now_dt + timedelta(seconds=interval_sec)).isoformat()
                cooldown_until = dom["cooldown_until"]
                if args.get("clear_cooldown"):
                    cooldown_until = None

                self.conn.execute(
                    """
                    UPDATE domains
                    SET next_due_at = COALESCE(?, next_due_at),
                        cooldown_until = ?
                    WHERE domain_id = ?
                    """,
                    (next_due, cooldown_until, domain_id),
                )
                local_indicator["cleared_discretion_count"] = cleared_cur.rowcount
                local_indicator["advanced_due"] = bool(args.get("advance_due"))
                local_indicator["cleared_cooldown"] = bool(args.get("clear_cooldown"))

            next_rev = int(dom["registry_rev"]) + 1
            self.conn.execute(
                "UPDATE domains SET registry_rev = ?, updated_at = ? WHERE domain_id = ?",
                (next_rev, now_iso, domain_id),
            )
            status = self._recompute_domain_status(domain_id, now_iso)

        write_domain_snapshot(self.conn, domain_id, self.state_dir)
        return {
            "resolved": True,
            "domain_id": domain_id,
            "decision": decision,
            "status": status,
            "registry_rev": next_rev,
            "indicator": local_indicator,
        }

    def pull_mandate(self, args: dict[str, Any]) -> dict[str, Any]:
        domain_id = args["domain_id"]
        now_dt = datetime.now(timezone.utc)
        now_iso = now_dt.isoformat()
        ttl_sec = int(args.get("ttl_sec", 900))

        with self._tx():
            dom = self.conn.execute(
                "SELECT * FROM domains WHERE domain_id = ?",
                (domain_id,),
            ).fetchone()
            if dom is None:
                raise ValueError(f"Unregistered domain_id: {domain_id}")

            lease_epoch = self._assert_lease(dom, args, now_dt)
            self._expire_stale_mandates(domain_id, now_dt, now_iso)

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

    def get_snapshot(self, args: dict[str, Any]) -> dict[str, Any]:
        domain_id = args["domain_id"]
        now_dt = datetime.now(timezone.utc)
        with self._tx():
            dom = self.conn.execute(
                "SELECT * FROM domains WHERE domain_id = ?",
                (domain_id,),
            ).fetchone()
            if dom is None:
                raise ValueError(f"Unregistered domain_id: {domain_id}")
            self._assert_lease(dom, args, now_dt)
            snap_path = write_domain_snapshot(self.conn, domain_id, self.state_dir)

        loaded = yaml.safe_load(snap_path.read_text(encoding="utf-8")) or {}
        return {
            "domain_id": domain_id,
            "snapshot_path": str(snap_path),
            "snapshot": loaded,
        }

    def list_snapshots(self, _args: dict[str, Any]) -> dict[str, Any]:
        self.state_dir.mkdir(parents=True, exist_ok=True)
        files = sorted(self.state_dir.glob("*_state.yml"))
        items = []
        for p in files:
            data = yaml.safe_load(p.read_text(encoding="utf-8")) or {}
            items.append(
                {
                    "domain_id": data.get("domain_id") or p.stem.removesuffix("_state"),
                    "path": str(p),
                    "updated_at": data.get("updated_at"),
                    "status": data.get("status"),
                    "registry_rev": data.get("registry_rev"),
                }
            )
        return {"snapshots": items}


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
                        "transport": "custom-yaml-stdio",
                        "tools": [
                            "register_domain",
                            "report_telemetry",
                            "pull_mandate",
                            "resolve_flags",
                            "resolve_discretion",
                            "get_snapshot",
                            "list_snapshots",
                        ],
                    },
                }
            elif op in (
                "register_domain",
                "report_telemetry",
                "pull_mandate",
                "resolve_flags",
                "resolve_discretion",
                "get_snapshot",
                "list_snapshots",
            ):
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
    base, _profile = resolve_base_dir(sys.argv[1:])
    gov = MoiraiGovernor(
        db_path=base / "registry.db",
        schema_path=Path(__file__).with_name("registry.sql"),
        state_dir=base / "state",
    )
    serve_stdio(gov)