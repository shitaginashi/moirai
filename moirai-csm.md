# CLI Flags Contract
moirai [--once | --loop] [--dry-run] [--stage STAGE] [--platform TARGET]
       [--interval-sec SEC] [--min-gap-sec SEC] [--daily-cap N]
       [--seed INT] [--data-root PATH] [--json-log]

Flag		Type / Default		Behavior & Guardrail
--once		flag (default mode)		Executes a single bounded pipeline pass and exits immediately (standard target for systemd Type=oneshot timers).
--loop		flag		Runs continuous sequential ticks separated by --interval-sec; mutually exclusive with --once.
--dry-run		flag (false)		Runs read/compile stages normally, blocks external API writes in publisher, writes planned actions to /home/kuro/data/logs/moirai_dryrun.jsonl, and does not mutate depot/ready or quota counters.
--stage		all | harvest | kuma | herald | publish (default: all)		Restricts execution to one stage (e.g., --stage harvest for the unattended kuma power-up/harvest timer, or --stage publish for manual egress smoke tests).
--platform		all | BS | MA (default: all)		Filters egress/quota checks to Bluesky (bsky_p0) or Mastodon (mastodon_p0).
--interval-sec		int (28800 / 8h)		Sleep duration between ticks when --loop is active; ignored under --once.
--min-gap-sec		int (900 / 15m)		Minimum elapsed seconds enforced between live posts per platform (BS, MA).
--daily-cap		int (4)		Hard 24h rolling post ceiling per platform (BS, MA) during initial telemetry collection.
--seed		int (optional)		Deterministic PRNG seed for bounded inter-stage jitter (0–120s); omitted = 0s jitter.
--data-root		path (/home/kuro/data)		Root runtime directory; fails loudly if path or required sidecars are missing.
--json-log		flag (false)		Emits structured single-line JSON events to stdout for journald / headless parsing.

## Exit Codes Contract
Designed so systemd (SuccessExitStatus= / RestartPreventExitStatus=) and shell wrappers can distinguish clean skips (lock held, cooldown active, empty queue) from hard faults:
Code	Constant		Meaning		systemd / Wrapper Action
0	EX_OK		Requested stage(s) completed cleanly (including --dry-run passes).		Clean completion.
1	EX_STAGE_FAIL		Downstream stage (harvester, kuma, herald, or publisher) returned non-zero.		Alert / mark unit failed.
2	EX_USAGE		Invalid CLI flag combination or missing argument.		Do not retry; fix invocation.
10	EX_LOCKED		Another moirai instance already holds /home/kuro/data/work/moirai.lock.		Treat as benign skip (SuccessExitStatus=10).
11	EX_CADENCE_HOLD		Skipped publish because --min-gap-sec cooldown or --daily-cap is active.		Treat as benign skip (SuccessExitStatus=11).
12	EX_QUEUE_EMPTY		No eligible payloads found in depot/ready for target --platform.		Treat as benign skip (SuccessExitStatus=12).
20	EX_CONFIG_MISSING		Missing/unreadable api_credentials.yml or required sidecar (kjv.yml, ds0p.yml, branding.yml).		Halt loudly; manual intervention required.
21	EX_SCHEMA_INVALID		Payload or precursor failed canonical schema or SHA-256 integrity check.		Route payload to depot/failed and exit non-zero.
22	EX_DB_FAULT		SQLite lock timeout, missing table, or integrity error in harvester.db / telemetry.db.		Halt loudly; inspect DB before next tick.
