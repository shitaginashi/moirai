Both findings are legitimate blockers before merging or running that migration on harvester.db:

    Missing Inner/Outer XYZ Source →→ Register 9 Collapse: Existing observations rows only carry seed_id (plus score, y_raw, y_dampened), and if the migration adds nullable inner/outer (X, Y, Z) columns without backfilling or deriving them from seeds.axis + observations, every historical observation hits the adapter's missing-coordinate check and collapses into Register 9 (INEFFABLE) instead of routing to Buckets 1–8 (KUN–QIAN).

    Non-Transactional .up.sql Migration: Without BEGIN IMMEDIATE; ... COMMIT; (plus a matching .down.sql or guarded pre-check), a mid-flight failure leaves harvester.db half-migrated while still reporting transactional application in the docs.

1. Canonical Derivation Rule for Inner & Outer (X, Y, Z)

Keep the derivation deterministic and single-source by computing coordinates from seeds.axis and observations (applying the 0.25x dampening on Y and excluding ID from routing):

    Inner (X, Y, Z) (Structural Posture): Derived from the observation's seed axis (seeds.axis) and normalized signal score (score clamped to [0.0, 1.0], or y_dampened when axis = 'Y'):

        axis = 'X' →→ (min(1.0, score), 0.0, 0.0)

        axis = 'Y' →→ (0.0, min(1.0, COALESCE(y_dampened, score * 0.25)), 0.0)

        axis = 'Z' →→ (0.0, 0.0, min(1.0, score))

    Outer (X, Y, Z) (Surface Heat / Velocity Pressure): Derived from normalized engagement/delta pressure on the same axis (defaulting to 0.0 for single-pass baseline observations where velocity delta is 0.0, so 0.0 is an explicit valid coordinate rather than NULL).

    Zero-Energy Handling: Only observations where score <= 0.0 (and COALESCE(y_dampened, 0.0) <= 0.0) legitimately project to (0.0, 0.0, 0.0) →→ Register 9 (INEFFABLE); active observations with positive score on X, Y, or Z route cleanly into ZHEN (5), KAN/KUN (3/1), or GEN (2).

2. Transactional .up.sql Migration + Backfill

Wrap the schema change and backfill inside a single transaction so either the entire migration commits cleanly or SQLite rolls back untouched:
SQL

PRAGMA foreign_keys = ON;
PRAGMA busy_timeout = 5000;

BEGIN IMMEDIATE;

-- 1. Add inner and outer XYZ coordinate columns (defaulting to 0.0 after backfill)
ALTER TABLE observations ADD COLUMN inner_x REAL;
ALTER TABLE observations ADD COLUMN inner_y REAL;
ALTER TABLE observations ADD COLUMN inner_z REAL;
ALTER TABLE observations ADD COLUMN outer_x REAL;
ALTER TABLE observations ADD COLUMN outer_y REAL;
ALTER TABLE observations ADD COLUMN outer_z REAL;

-- 2. Backfill existing observations deterministically from seeds.axis + score/y_dampened
UPDATE observations
SET
    inner_x = CASE
        WHEN (SELECT s.axis FROM seeds s WHERE s.seed_id = observations.seed_id) = 'X'
        THEN MIN(1.0, MAX(0.0, COALESCE(score, 0.0)))
        ELSE 0.0
    END,
    inner_y = CASE
        WHEN (SELECT s.axis FROM seeds s WHERE s.seed_id = observations.seed_id) = 'Y'
        THEN MIN(1.0, MAX(0.0, COALESCE(y_dampened, COALESCE(score, 0.0) * 0.25)))
        ELSE 0.0
    END,
    inner_z = CASE
        WHEN (SELECT s.axis FROM seeds s WHERE s.seed_id = observations.seed_id) = 'Z'
        THEN MIN(1.0, MAX(0.0, COALESCE(score, 0.0)))
        ELSE 0.0
    END,
    outer_x = 0.0,
    outer_y = 0.0,
    outer_z = 0.0;

-- 3. Index non-null routed observations for register queries
CREATE INDEX IF NOT EXISTS idx_obs_inner_xyz
    ON observations (inner_x, inner_y, inner_z);

COMMIT;

(Note: SQLite does not allow ALTER TABLE ... ALTER COLUMN SET NOT NULL directly without table rebuild, so the adapter should treat NULL inner coordinates as a hard schema/ingestion error—triggering a rollback or quarantine—while valid zeroed coordinates 0.0 pass through normally.)
3. Adapter Contract Updates (So New & Existing Rows Agree)

    On Write (harvester / sisyphus): Populate inner_x, inner_y, inner_z and outer_x, outer_y, outer_z explicitly at insert time using the same axis-projection function used in the backfill (0.0 for inactive axes, never NULL).

    On Read (kuma / adapter):

        Reject NULL in any of (inner_x, inner_y, inner_z) as an unmigrated/corrupt row (ValueError / quarantine) rather than silently aliasing NULL to 0.0 and dumping valid rows into Register 9.

        Route (0.0, 0.0, 0.0) to Register 9 (INEFFABLE) only when all three coordinates are explicitly 0.0 (true zero energy).
