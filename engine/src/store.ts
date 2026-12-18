import { pool } from "./db.js";

export interface Run { run_id: string; workflow_name: string; input: unknown; lease_token: string; }
export interface Event { seq: number; type: string; name: string | null; payload: any; }
export class LeaseLostError extends Error {}

export async function createRun(name: string, input: unknown, key: string | null) {
  const made = await pool.query(
    `INSERT INTO engine.runs (workflow_name, input, idempotency_key) VALUES ($1, $2::jsonb, $3)
     ON CONFLICT (idempotency_key) DO NOTHING RETURNING *`,
    [name, JSON.stringify(input), key]);
  if (made.rows[0]) return { run: made.rows[0], created: true };
  const old = await pool.query("SELECT * FROM engine.runs WHERE idempotency_key = $1", [key]);
  return { run: old.rows[0], created: false };
}


// Takes a queued run, or a running one whose worker stopped renewing its lease.
export async function claim(owner: string, names: string[], leaseMs: number): Promise<Run | undefined> {
  const { rows } = await pool.query(
    `UPDATE engine.runs SET status = 'running', lease_owner = $1, lease_token = lease_token + 1,
       lease_expires_at = now() + $3 * interval '1 millisecond'
     WHERE run_id = (
       SELECT run_id FROM engine.runs
       WHERE workflow_name = ANY($2)
         AND (status = 'queued' OR (status = 'running' AND lease_expires_at < now()))
       ORDER BY created_at FOR UPDATE SKIP LOCKED LIMIT 1)
     RETURNING *`,
    [owner, names, leaseMs]);
  return rows[0];
}

export async function heartbeat(run: Run, leaseMs: number) {
  await pool.query(
    `UPDATE engine.runs SET lease_expires_at = now() + $3 * interval '1 millisecond'
     WHERE run_id = $1 AND lease_token = $2 AND status = 'running'`,
    [run.run_id, run.lease_token, leaseMs]);
}

export async function history(runId: string): Promise<Event[]> {
  const { rows } = await pool.query(
    "SELECT seq, type, name, payload FROM engine.history_events WHERE run_id = $1 ORDER BY seq", [runId]);
  return rows;
}

export interface Finish { status: "completed" | "failed"; result?: unknown; error?: string; }

// Fenced write: only the holder of the newest lease token may change the run.
export async function append(run: Run, event: Event, finish?: Finish) {
  const c = await pool.connect();
  try {
    await c.query("BEGIN");
    const ok = await c.query(
      "SELECT 1 FROM engine.runs WHERE run_id = $1 AND lease_token = $2 AND status = 'running' FOR UPDATE",
      [run.run_id, run.lease_token]);
    if (ok.rowCount === 0) throw new LeaseLostError("lease lost");
    await c.query(
      "INSERT INTO engine.history_events (run_id, seq, type, name, payload) VALUES ($1,$2,$3,$4,$5::jsonb)",
      [run.run_id, event.seq, event.type, event.name, JSON.stringify(event.payload ?? null)]);
    if (finish) {
      await c.query(
        "UPDATE engine.runs SET status = $2, result = $3::jsonb, error = $4::jsonb, lease_owner = NULL WHERE run_id = $1",
        [run.run_id, finish.status, JSON.stringify(finish.result ?? null), JSON.stringify(finish.error ?? null)]);
    }
    await c.query("COMMIT");
  } catch (e) {
    await c.query("ROLLBACK");
    throw e;
  } finally {
    c.release();
  }
}

export async function pause(run: Run, error: string) {
  await pool.query(
    "UPDATE engine.runs SET status = 'paused', error = $3::jsonb WHERE run_id = $1 AND lease_token = $2",
    [run.run_id, run.lease_token, JSON.stringify(error)]);
}

