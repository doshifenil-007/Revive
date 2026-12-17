-- Phase 0 schema. Safe to run many times.
CREATE TABLE IF NOT EXISTS runs (
    id     SERIAL PRIMARY KEY,
    name   TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'queued'
);

-- One row per finished step = the "save point".
CREATE TABLE IF NOT EXISTS steps (
    run_id TEXT NOT NULL,
    seq    INT  NOT NULL,
    name   TEXT NOT NULL,
    result JSONB,
    PRIMARY KEY (run_id, seq)
);

-- Fake outside world: one row every time a step REALLY executes.
CREATE TABLE IF NOT EXISTS side_effects (
    id          BIGSERIAL PRIMARY KEY,
    run_id      TEXT NOT NULL,
    seq         INT  NOT NULL,
    name        TEXT NOT NULL,
    executed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

