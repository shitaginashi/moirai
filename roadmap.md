
# project: DS0P_branding_pipeline
current_state:
  functional_incomplete: [harvester, kuma, herald]
  verified_mock: precursor_to_json
  untested: publish
## architecture_decisions:
  lolth_role: orchestration_only # keep network I/O decoupled from DAG/state routing
  publisher_role: thin_egress_worker # deterministic script/adapter consuming depot/ready
  scheduler_role: test_harness_first # deterministic cron/loop wrapper for dev & telemetry
## objective: resume_posting_asap_for_telemetry
hosts:
  - kuro # 192.168.4.23/22, harvester/kuma/depot (/home/kuro/data)
  - shiro # RTX 4090, local execution/testing
## priority_order:
  - P0: unblocks_live_posts_and_metrics
  - P1: stabilises_loop_and_guardrails
  - P2: deferred_heavy_build_or_manual_bypass

### P0: Unblock Live Publishing & Telemetry (Immediate)

    Egress Smoke Test (publish.py against depot/ready): Wire the mocked precursor JSON output directly into a minimal Bluesky (alxledante.bsky.social) and Mastodon (universeodon.com) publisher script; verify auth tokens in api_credentials.yml, post 1 live test payload per network, and capture post IDs/URLs.

    Telemetry Ledger Table: Record post_id, platform, precursor_id, published_at, character_count, and sidecar_hash on successful dispatch so every post from day one has a join key for engagement metrics.

    Dev Test-Harness Scheduler (--once / --interval): Wrap the existing harvester -> kuma -> herald -> publish chain in a lightweight deterministic runner with explicit cadence limits (e.g., max N posts/day, minimum gap between posts) and halt-loudly error exits.

### P1: Close Incomplete Loops in harvest / kuma / herald

    End-to-End Live Payload Flow: Replace the mocked precursor JSON fixture with live harvester.db (first_seen_at keyed, non-English filtered) -> kuma -> herald (kjv.yml, ds0p.yml, branding.yml) output feeding depot/ready.

    Failure Routing & Audit (depot/failed): Ensure lolth routes HTTP 429/5xx vs. schema/budget rejections cleanly and logs exact failure reasons without silent retries.

    Engagement Poller (Read-Only Telemetry): Add a simple periodic fetch of likes/reposts/replies keyed to the post_id telemetry table so post performance is measurable.

### P2: Manual Bypass / Deferred Heavy Build (Expected to Be Clobbered by P3)

    FSR & Full Autonomous Governance: Defer complex self-tuning governance rules, multi-network expansion (Meta/Reddit), and statistical bear_fsm spike thresholds until 30–60 days of live post telemetry exist—accepting that P3 will refactor or replace P2 scaffolding.
