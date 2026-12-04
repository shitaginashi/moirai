# Moirai & Domain Manager Architecture

## Overview

This repository implements a **registry-driven, stateful governance architecture** decoupled from domain-specific execution via **Model Context Protocol (`stdio` MCP)** and **frame-local hydration**.

- **`moirai` (Abstract Governor):** Owns the central registry (`registry.db`), atomic YAML state snapshots (`state/<domain>_state.yml`), schedule polarity evaluation (`fixed`, `event`, `hybrid_pressure`), cooldown/preemption rules, and mandate issuance. Contains zero domain-specific file paths, platform rules, or publishing logic.
- **Domain Managers (e.g., `lolth` on `kuro`):** Own domain state, local databases/sidecars/ledgers, and subcomponent orchestration (`sisyphus`, `kuma`, `envoy`). Hydrate abstract `moirai` mandates into concrete execution payloads and sprout normalized telemetry/flags back upstream.
- **Leaf Workers:** Execute bounded tasks (`harvest`, `kuma` projection, `herald` staging, `envoy` dispatch). `envoy` never self-initiates without a valid mandate.

---

## Core Design Principles

1. **DAG + Hook/Flag Over Broad `try/catch`:** Explicit preconditions, post-hooks, and durable flags (`NEEDS_DISCRETION`, `PRESSURE_SPIKE`, `BLOCKED`) govern transitions rather than swallowing exceptions in broad catch blocks. Agents spawn on demand when discretion is required and exit once state is resolved.
2. **TOML Config vs. YAML Ledger:**
   - **`.toml`:** Static topology, cadence/threshold bounds, and abstract `[ui]` widget/action hints.
   - **`.yml` / SQLite:** Mutable runtime state, open flags, active mandates, cooldowns, and receipts.
   - **JSON:** Reserved for wire boundaries (`stdio` MCP JSON-RPC) and required downstream artifacts (such as staged precursor payloads).
3. **`stdio` First for Local/Spawner Transport:** Avoids local port/auth/socket overhead; non-protocol logging stays strictly on `stderr` or log files so `stdout` carries clean protocol messages. Cross-host transport (`shiro` <-> `kuro`) enforces IPv6 and Wake-on-LAN where configured[cite: 3].
4. **Read-Only State Lens First:** The UI/HUD (starting with Jupyter and evolving toward dynamic/generative dashboards) projects backend state without owning workflow truth.

---

## Schedule Polarities

- **`fixed`:** Calendar/deadline or interval-driven execution (e.g., recurring multi-day publishing cadence).
- **`event`:** Timestamp-bound commitments that surface alerts/readiness state rather than silent background dispatch.
- **`hybrid_pressure`:** Baseline interval fallback paired with pressure-threshold preemption; when a pressure spike triggers early dispatch (respecting cooldown floors), it can skip/absorb the next baseline interval.

---

## MCP Contract (`stdio`)

`moirai` exposes three core tools over `stdio`:

- `register_domain`: Registers or updates a domain's polarity, cadence/cooldown bounds, pressure trigger, and host/manager metadata.
- `report_telemetry`: Accepts normalized telemetry deltas, raised flags, and mandate execution receipts from a domain manager; updates registry state and writes an atomic YAML snapshot.
- `pull_mandate`: Evaluates registry state, cooldowns, pressure, and open discretion flags for a domain, returning an atomic directive (`HOLD`, `EXECUTE_PREEMPT`, `EXECUTE_EVERGREEN`, `SKIP_NEXT`, `SPAWN_AGENT`) with a `mandate_id` and TTL.

---

## Phased Roadmap

1. **Phase 1 — `moirai` Core & `stdio` MCP:** SQLite registry DDL, atomic YAML snapshot writer, polarity/cooldown/preemption engine, and `stdio` MCP server (`register_domain`, `report_telemetry`, `pull_mandate`).
2. **Phase 2 — `lolth` & `ds0p` Frame Hydration:** Register `DS0P` (carrying 8h grid/ramp rules and `EX_*` skip vs. fault mapping), distill local harvest/projection/ledger state into `report_telemetry`, and hydrate mandates into concrete `envoy` payloads (`--dry-run` verified)[cite: 1, 2, 4].
3. **Phase 3 — Gated `envoy` & Discretion Loops:** Require active `mandate_id` for `envoy` egress, record receipts back through `lolth` to `moirai`, and wire flag-triggered scoped agent spawning on `NEEDS_DISCRETION`.
4. **Phase 4 — Read-Only State Lens:** Build a unified TOML + YAML/SQLite projection loader and Jupyter HUD exposing domain status, pressure, flags, and receipts.
5. **Phase 5 — Multi-Domain & Operator Commands:** Onboard additional domains (YouTube cadence, calendar events, balance pressure probes, `noto` KG tasks) via `.toml` registration and wire explicit operator actions (`sort`, `cull`, overrides).