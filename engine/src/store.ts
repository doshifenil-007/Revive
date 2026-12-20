
import { pool } from "./db.js";

export interface Run {
  run_id: string;
  workflow_name: string;
  input: unknown;
  lease_token: number;
}

export interface Event {
  seq: number;
  type: string;
  name: string | null;
  payload: any;
}

export class LeaseLostError extends Error {
  constructor(message = "lease lost") {
    super(message);
    this.name = "LeaseLostError";
  }
}

// Create a workflow run and its WorkflowStarted history event atomically.
export async function createRun(
  name: string,
  input: unknown,
  key: string | null
) {
  const c = await pool.connect();

  try {
    await c.query("BEGIN");

    const made = await c.query(
      `INSERT INTO engine.runs (workflow_name, input, idempotency_key)
       VALUES ($1, $2::jsonb, $3)
       ON CONFLICT (idempotency_key) DO NOTHING
       RETURNING *`,
      [name, JSON.stringify(input), key]
    );

    if (made.rows[0]) {
      const run = made.rows[0];

      await c.query(
        `INSERT INTO engine.history_events
         (run_id, seq, type, name, payload)
         VALUES ($1, 1, 'WorkflowStarted', $2, $3::jsonb)`,
        [run.run_id, name, JSON.stringify({ input })]
      );

      await c.query("COMMIT");

      return { run, created: true };
    }

    await c.query("COMMIT");

    if (key === null) {
      throw new Error("Run creation failed unexpectedly");
    }

    const old = await pool.query(
      "SELECT * FROM engine.runs WHERE idempotency_key = $1",
      [key]
    );

    if (!old.rows[0]) {
      throw new Error("Idempotent run could not be found");
    }

    return { run: old.rows[0], created: false };
  } catch (e) {
    await c.query("ROLLBACK");
    throw e;
  } finally {
    c.release();
  }
}

// Permanently stop runs that have exhausted their attempt limit.
export async function markExhaustedRunsDead() {
  const { rowCount } = await pool.query(
    `UPDATE engine.runs
     SET status = 'dead',
         dead_at = COALESCE(dead_at, now()),
         lease_owner = NULL,
         lease_expires_at = NULL
     WHERE attempts >= max_attempts
       AND (
         status = 'queued'
         OR (status = 'running' AND lease_expires_at < now())
       )`
  );

  return rowCount ?? 0;
}

// Claim queued work or recover a run whose worker lease expired.
// Every new claim increments both the attempt count and fencing token.
export async function claim(
  owner: string,
  names: string[],
  leaseMs: number
): Promise<Run | undefined> {
  await markExhaustedRunsDead();

  const { rows } = await pool.query(
    `UPDATE engine.runs
     SET status = 'running',
         lease_owner = $1,
         lease_token = lease_token + 1,
         lease_expires_at = now() + $3 * interval '1 millisecond',
         attempts = attempts + 1,
         last_attempt_at = now()
     WHERE run_id = (
       SELECT run_id
       FROM engine.runs
       WHERE workflow_name = ANY($2)
         AND attempts < max_attempts
         AND (
           status = 'queued'
           OR (
             status = 'running'
             AND lease_expires_at < now()
           )
         )
       ORDER BY created_at
       FOR UPDATE SKIP LOCKED
       LIMIT 1
     )
     RETURNING *`,
    [owner, names, leaseMs]
  );

  return rows[0];
}

// Renew the lease only if this worker still owns the current fencing token.
export async function heartbeat(run: Run, leaseMs: number) {
  const result = await pool.query(
    `UPDATE engine.runs
     SET lease_expires_at = now() + $3 * interval '1 millisecond'
     WHERE run_id = $1
       AND lease_token = $2
       AND status = 'running'
       AND lease_expires_at > now()`,
    [run.run_id, run.lease_token, leaseMs]
  );

  if (result.rowCount === 0) {
    throw new LeaseLostError("Cannot heartbeat: lease lost or expired");
  }
}

// Load workflow history in sequence order.
export async function history(runId: string): Promise<Event[]> {
  const { rows } = await pool.query(
    `SELECT seq, type, name, payload
     FROM engine.history_events
     WHERE run_id = $1
     ORDER BY seq`,
    [runId]
  );

  return rows;
}

export interface Finish {
  status: "completed" | "failed";
  result?: unknown;
  error?: string;
}

// Fenced write: only the current worker can append an event or finish a run.
export async function append(
  run: Run,
  event: Event,
  finish?: Finish
) {
  const c = await pool.connect();

  try {
    await c.query("BEGIN");

    const ok = await c.query(
      `SELECT 1
       FROM engine.runs
       WHERE run_id = $1
         AND lease_token = $2
         AND status = 'running'
         AND lease_expires_at > now()
       FOR UPDATE`,
      [run.run_id, run.lease_token]
    );

    if (ok.rowCount === 0) {
      throw new LeaseLostError("Cannot append: lease lost or expired");
    }

    await c.query(
      `INSERT INTO engine.history_events
       (run_id, seq, type, name, payload)
       VALUES ($1, $2, $3, $4, $5::jsonb)`,
      [
        run.run_id,
        event.seq,
        event.type,
        event.name,
        JSON.stringify(event.payload ?? null)
      ]
    );

    if (finish) {
      await c.query(
        `UPDATE engine.runs
         SET status = $2,
             result = $3::jsonb,
             error = $4::jsonb,
             lease_owner = NULL,
             lease_expires_at = NULL
         WHERE run_id = $1
           AND lease_token = $5`,
        [
          run.run_id,
          finish.status,
          JSON.stringify(finish.result ?? null),
          JSON.stringify(finish.error ?? null),
          run.lease_token
        ]
      );
    }

    await c.query("COMMIT");
  } catch (e) {
    await c.query("ROLLBACK");
    throw e;
  } finally {
    c.release();
  }
}

// Retry a failed attempt if the retry budget remains.
// Otherwise permanently mark the run as dead.
export async function retry(run: Run, error: string) {
  const result = await pool.query(
    `UPDATE engine.runs
     SET status = CASE
           WHEN attempts < max_attempts THEN 'queued'
           ELSE 'dead'
         END,
         error = $3::jsonb,
         dead_at = CASE
           WHEN attempts >= max_attempts THEN now()
           ELSE NULL
         END,
         lease_owner = NULL,
         lease_expires_at = NULL
     WHERE run_id = $1
       AND lease_token = $2
       AND status = 'running'`,
    [run.run_id, run.lease_token, JSON.stringify(error)]
  );

  if (result.rowCount === 0) {
    throw new LeaseLostError("Cannot retry: lease lost");
  }
}

// Explicitly pause a run owned by the current worker.
export async function pause(run: Run, error: string) {
  const result = await pool.query(
    `UPDATE engine.runs
     SET status = 'paused',
         error = $3::jsonb,
         lease_owner = NULL,
         lease_expires_at = NULL
     WHERE run_id = $1
       AND lease_token = $2
       AND status = 'running'`,
    [run.run_id, run.lease_token, JSON.stringify(error)]
  );

  if (result.rowCount === 0) {
    throw new LeaseLostError("Cannot pause: lease lost");
  }
}
