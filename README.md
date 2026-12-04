# Moirai & Domain Orchestration

Registry-driven, stateful governance and execution architecture built around **MCP over `stdio`**, **TOML/YAML state separation**, and **frame-local hydration**.

## Architecture at a Glance

- **`moirai` (Abstract Governor):** Owns the central SQLite registry (`registry.db`), atomic YAML state snapshots (`state/<domain>_state.yml`), schedule polarity evaluation (`fixed`, `event`, `hybrid_pressure`), lease bumping/fencing, cooldown floors, and mandate issuance. Contains zero domain-specific paths, platform rules, or publishing logic.
- **Domain Managers (`lolth`, plus future managers):** Own domain state, local databases/sidecars/ledgers, and subcomponent orchestration (`sisyphus`, `kuma`, `envoy`). Hydrate abstract `moirai` mandates into concrete local actions and report normalized telemetry and flags upstream.
- **Leaf Workers:** Execute bounded tasks (`harvest`, `kuma` projection, `herald` staging, `envoy` dispatch). `envoy` executes strictly on valid mandates and never self-initiates.
- **State Lens / HUD:** Read-only projection over backend state (starting with Jupyter and evolving toward dynamic/generative dashboards), with explicit operator commands (`sort`, `cull`, overrides) wired later without blocking core execution.

## Core Contracts & Conventions

- **TOML Config vs. YAML Ledger:**
  - **`.toml`:** Static domain topology, schedule polarity/thresholds, lease defaults, and abstract `[ui]` widget/action hints.
  - **`.yml` / SQLite:** Mutable runtime state, open flags, active mandates, cooldowns, lease epochs, and receipts.
  - **JSON:** Restricted to wire boundaries (`stdio` MCP JSON-RPC) and required downstream payloads (such as staged precursor JSON files).
- **Transport (`stdio` First):** Local and subprocess interactions use `stdio` MCP so ports, sockets, and auth overhead stay out of the way. All non-protocol logs go to `stderr` or log files so `stdout` carries clean JSON-RPC messages. Cross-host orchestration (`shiro` <-> `kuro`) enforces IPv6 and uses Wake-on-LAN where configured.
- **Single-Active-Client Lease & Bumping:** Each registered domain tracks `active_client_id` and a monotonic `lease_epoch`. Re-registering bumps any prior client on that domain, fences/aborts unfulfilled mandates from older epochs, and rejects stale receipts or mandate pulls from bumped clients.
- **Schedule Polarities:**
  - `fixed`: Calendar/deadline or interval-driven execution.
  - `event`: Timestamp-bound commitments that surface alerts/readiness state rather than silent background dispatch.
  - `hybrid_pressure`: Baseline interval fallback paired with pressure-threshold preemption (with cooldown floors and optional next-slot absorption on early pressure dispatch).
- **DAG + Hook/Flag Over Broad `try/catch`:** Explicit preconditions, post-hooks, and durable flags (`PRESSURE_SPIKE`, `NEEDS_DISCRETION`, `BLOCKED`, `HARVEST_DRIFT`) govern state transitions; agents spawn on demand when discretion is required and exit once state is updated.

## MCP Tool Surface (`stdio`)

- `register_domain`: Registers or updates a domain's polarity, cadence/cooldown bounds, pressure trigger, and client/host lease (`client_id`, `client_mode`, `lease_epoch`).
- `report_telemetry`: Accepts normalized telemetry deltas, raised flags, and mandate receipts; updates registry state and writes an atomic YAML snapshot.
- `pull_mandate`: Evaluates open discretion flags, cooldowns, pressure triggers, and schedule due times, returning an atomic directive (`HOLD`, `EXECUTE_PREEMPT`, `EXECUTE_EVERGREEN`, `SKIP_NEXT`, `SPAWN_AGENT`) with `mandate_id` and TTL.

## Repository Layout (Target)

- `moirai/` — SQLite DDL (`registry.sql`), atomic YAML snapshot writer (`snapshot.py`), `stdio` MCP server (`moirai_mcp.py`), and `stdio` test harness (`test_moirai_stdio.py`).
- `domains/` — Domain `.toml` definitions (e.g., `ds0p.toml`, incorporating 8-hour grid/watch-ramp intervals and `[ui]` widget hints).
- `lolth/` — Local domain manager, frame hydrator, and `EX_*` / `RC_*` stage/status translator.
- `hud/` — Read-only projection helpers and Jupyter state notebook.

## Phased Roadmap

1. **Phase 1 — `moirai` Core, Lease Fencing & `stdio` MCP (Current):** Lock down SQLite registry DDL, atomic YAML snapshots, `hybrid_pressure` / `fixed` / `event` evaluation, `lease_epoch` bumping/fencing, and `stdio` test harness locally on `shiro` before waking `kuro`.
2. **Phase 2 — `lolth` & `ds0p` Frame Hydration:** Register `DS0P` (carrying 8h grid/ramp rules and semantic skip vs. fault mapping), distill local `sisyphus` / `kuma` / ledger state into `report_telemetry`, and hydrate mandates into concrete `envoy` payloads (`--dry-run` verified).
3. **Phase 3 — Gated `envoy` & Discretion Loops:** Require active `mandate_id` for `envoy` egress, sprout receipts back through `lolth` to `moirai`, and wire flag-triggered scoped agent spawning on `NEEDS_DISCRETION`.
4. **Phase 4 — Read-Only State Lens:** Build a unified `.toml` + `.yml`/SQLite projection loader and Jupyter HUD exposing domain status, pressure, flags, and receipts.
5. **Phase 5 — Multi-Domain Expansion & Operator Commands:** Onboard additional domains (YouTube cadence, calendar events, balance pressure probes, `noto` KG workflows) via `.toml` config and wire explicit operator actions (`sort`, `cull`, overrides).

## Workflow: Local Test -> Push -> Wake `kuro` -> E2E

1. Run local `stdio` tests on `shiro` and verify clean `moirai` state transitions and YAML snapshots.
2. Commit and push `README.md` and `moirai` updates to git.
3. Wake `kuro` via the `kuro` shell alias, pull the latest commit on `kuro`, and run end-to-end verification (`--dry-run` first).
