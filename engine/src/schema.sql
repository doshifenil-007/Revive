-- Separate schema, so Phase 0's "runs" table is never touched.
CREATE SCHEMA IF NOT EXISTS engine;
CREATE TABLE IF NOT EXISTS engine.runs (
  run_id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  workflow_name    TEXT NOT NULL,
  status           TEXT NOT NULL DEFAULT 'queued'
                   CHECK (status IN ('queued','running','paused','completed','failed')),
  input            JSONB NOT NULL,
  result           JSONB,
  error            JSONB,
  idempotency_key  TEXT UNIQUE,
  lease_owner      TEXT,
  lease_token      BIGINT NOT NULL DEFAULT 0,
  lease_expires_at TIMESTAMPTZ,
  created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS engine.history_events (
  run_id     UUID NOT NULL REFERENCES engine.runs(run_id),
  seq        INT  NOT NULL,
  type       TEXT NOT NULL,
  name       TEXT,
  payload    JSONB,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (run_id, seq)
);
-- Fake outside world: a repeated idempotency key is ignored.
CREATE TABLE IF NOT EXISTS engine.effects (
  idempotency_key TEXT PRIMARY KEY,
  action          TEXT NOT NULL
);


-- =========================================================
-- REVIVE PHASE 2: Reliability foundation
-- Safe to rerun; preserves existing Phase 0/1 data.
-- =========================================================

-- Add crash/retry tracking to existing workflow runs.
ALTER TABLE engine.runs
  ADD COLUMN IF NOT EXISTS attempts INTEGER NOT NULL DEFAULT 0;

ALTER TABLE engine.runs
  ADD COLUMN IF NOT EXISTS max_attempts INTEGER NOT NULL DEFAULT 5;

ALTER TABLE engine.runs
  ADD COLUMN IF NOT EXISTS last_attempt_at TIMESTAMPTZ;

ALTER TABLE engine.runs
  ADD COLUMN IF NOT EXISTS dead_at TIMESTAMPTZ;

-- Validate attempt limits.
-- Validate attempt limits safely on repeated schema runs.
ALTER TABLE engine.runs
  DROP CONSTRAINT IF EXISTS runs_attempts_valid;

ALTER TABLE engine.runs
  ADD CONSTRAINT runs_attempts_valid
  CHECK (attempts >= 0 AND max_attempts > 0);
-- Allow the engine to permanently stop poison runs.
ALTER TABLE engine.runs
  DROP CONSTRAINT IF EXISTS runs_status_check;

ALTER TABLE engine.runs
  ADD CONSTRAINT runs_status_check
  CHECK (
    status IN (
      'queued',
      'running',
      'paused',
      'completed',
      'failed',
      'dead'
    )
  );

-- Efficient lookup of expired running leases.
CREATE INDEX IF NOT EXISTS idx_engine_runs_expired_lease
  ON engine.runs (lease_expires_at)
  WHERE status = 'running';

-- Efficient lookup of queued work.
CREATE INDEX IF NOT EXISTS idx_engine_runs_queued
  ON engine.runs (created_at)
  WHERE status = 'queued';

-- Phase 2: Durable sleep / timer support
ALTER TABLE engine.runs
ADD COLUMN IF NOT EXISTS wake_at TIMESTAMPTZ NULL;

CREATE INDEX IF NOT EXISTS runs_wake_at_idx
ON engine.runs (wake_at)
WHERE status = 'queued';


-- REVIVE Phase 2: Durable signals

ALTER TABLE engine.runs
ADD COLUMN IF NOT EXISTS waiting_signal TEXT NULL;

CREATE TABLE IF NOT EXISTS engine.signals (
  run_id UUID NOT NULL REFERENCES engine.runs(run_id),
  signal_name TEXT NOT NULL,
  payload JSONB,
  received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (run_id, signal_name)
);

CREATE INDEX IF NOT EXISTS idx_engine_runs_waiting_signal
ON engine.runs (waiting_signal)
WHERE waiting_signal IS NOT NULL;
