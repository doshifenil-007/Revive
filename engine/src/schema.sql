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

