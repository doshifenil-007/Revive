
import { pool } from "./db.js";

export interface Run {
  run_id: string;
  workflow_name: string;
  input: unknown;
  lease_token: number;
  wake_at?: Date | string | null;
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

// Claim queued work whose wake-up time has arrived,
// or recover a run whose worker lease expired.
// Every new claim increments attempts and the fencing token.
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
         last_attempt_at = now(),
         wake_at = NULL
     WHERE run_id = (
       SELECT run_id
       FROM engine.runs
       WHERE workflow_name = ANY($2)
         AND attempts < max_attempts
         AND (
           (
             status = 'queued'
             AND waiting_signal IS NULL
             AND (wake_at IS NULL OR wake_at <= now())
           )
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

// Persist a sleep timer and release the worker lease.
// The run remains queued but cannot be claimed until wake_at.
export async function scheduleSleep(
  run: Run,
  wakeAt: Date,
  event: Event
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
      throw new LeaseLostError("Cannot schedule sleep: lease lost or expired");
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

    await c.query(
      `UPDATE engine.runs
       SET status = 'queued',
           wake_at = $3,
           lease_owner = NULL,
           lease_expires_at = NULL
       WHERE run_id = $1
         AND lease_token = $2
         AND status = 'running'`,
      [run.run_id, run.lease_token, wakeAt]
    );

    await c.query("COMMIT");
  } catch (e) {
    await c.query("ROLLBACK");
    throw e;
  } finally {
    c.release();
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

// Retry a failed attempt using durable exponential backoff and jitter.
// If the retry budget is exhausted, permanently mark the run as dead.
export async function retry(run: Run, error: string) {
  const baseDelayMs = Number(
    process.env.RETRY_BASE_DELAY_MS ?? 1000
  );

  const maxDelayMs = Number(
    process.env.RETRY_MAX_DELAY_MS ?? 30000
  );

  const jitterRatio = Number(
    process.env.RETRY_JITTER_RATIO ?? 0.2
  );

  if (
    !Number.isFinite(baseDelayMs) ||
    baseDelayMs < 1 ||
    !Number.isFinite(maxDelayMs) ||
    maxDelayMs < 1 ||
    maxDelayMs < baseDelayMs ||
    !Number.isFinite(jitterRatio) ||
    jitterRatio < 0 ||
    jitterRatio > 1
  ) {
    throw new Error(
      "Invalid retry configuration: delays must be positive, max delay must be >= base delay, and jitter ratio must be between 0 and 1"
    );
  }

  const c = await pool.connect();

  try {
    await c.query("BEGIN");

    // Lock and verify that this worker still owns a valid lease.
    const current = await c.query(
      `SELECT attempts, max_attempts
       FROM engine.runs
       WHERE run_id = $1
         AND lease_token = $2
         AND status = 'running'
         AND lease_expires_at > now()
       FOR UPDATE`,
      [run.run_id, run.lease_token]
    );

    if (current.rowCount === 0) {
      throw new LeaseLostError("Cannot retry: lease lost or expired");
    }

    const attempts = Number(current.rows[0].attempts);
    const maxAttempts = Number(current.rows[0].max_attempts);

    // No retry budget remains: mark the run dead.
    if (attempts >= maxAttempts) {
      await c.query(
        `UPDATE engine.runs
         SET status = 'dead',
             error = $3::jsonb,
             dead_at = COALESCE(dead_at, now()),
             wake_at = NULL,
             lease_owner = NULL,
             lease_expires_at = NULL
         WHERE run_id = $1
           AND lease_token = $2
           AND status = 'running'`,
        [run.run_id, run.lease_token, JSON.stringify(error)]
      );

      await c.query("COMMIT");

      console.error(
        `[RETRY] Run ${run.run_id} exhausted attempts (${attempts}/${maxAttempts}); marked dead`
      );

      return;
    }

    // Exponential delay: 1s, 2s, 4s, 8s ... by default.
    const exponent = Math.max(0, attempts - 1);
    const exponentialDelay = baseDelayMs * Math.pow(2, exponent);
    const cappedDelay = Math.min(exponentialDelay, maxDelayMs);

    // Apply random jitter to prevent many workers retrying simultaneously.
    const jitter = cappedDelay * jitterRatio;
    const actualDelay = Math.max(
      0,
      cappedDelay + (Math.random() * 2 - 1) * jitter
    );

    const wakeAt = new Date(Date.now() + actualDelay);

    await c.query(
      `UPDATE engine.runs
       SET status = 'queued',
           error = $3::jsonb,
           dead_at = NULL,
           wake_at = $4,
           lease_owner = NULL,
           lease_expires_at = NULL
       WHERE run_id = $1
         AND lease_token = $2
         AND status = 'running'`,
      [
        run.run_id,
        run.lease_token,
        JSON.stringify(error),
        wakeAt
      ]
    );

    await c.query("COMMIT");

    console.log(
      `[RETRY] Run ${run.run_id} retry ${attempts}/${maxAttempts} scheduled in ${Math.round(actualDelay)}ms`
    );
  } catch (e) {
    await c.query("ROLLBACK");
    throw e;
  } finally {
    c.release();
  }
}

// Explicitly pause a run owned by the current worker.
export async function pause(run: Run, error: string) {
  const result = await pool.query(
    `UPDATE engine.runs
     SET status = 'paused',
         error = $3::jsonb,
         wake_at = NULL,
         lease_owner = NULL,
         lease_expires_at = NULL
     WHERE run_id = $1
       AND lease_token = $2
       AND status = 'running'
       AND lease_expires_at > now()`,
    [run.run_id, run.lease_token, JSON.stringify(error)]
  );

  if (result.rowCount === 0) {
    throw new LeaseLostError("Cannot pause: lease lost or expired");
  }
}

export async function waitForSignal(
  run: Run,
  signalName: string,
  event: Event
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
      throw new LeaseLostError("Cannot wait for signal: lease lost");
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

    await c.query(
      `UPDATE engine.runs
       SET status = 'queued',
           waiting_signal = $3,
           wake_at = NULL,
           lease_owner = NULL,
           lease_expires_at = NULL
       WHERE run_id = $1
         AND lease_token = $2
         AND status = 'running'`,
      [run.run_id, run.lease_token, signalName]
    );

    await c.query("COMMIT");
  } catch (e) {
    await c.query("ROLLBACK");
    throw e;
  } finally {
    c.release();
  }
}

// --------------------------------------------------
// SIGNAL DELIVERY
// --------------------------------------------------

function serializeSignalPayload(payload: unknown): string {
  let serialized: string | undefined;

  try {
    serialized = JSON.stringify(payload);
  } catch {
    throw new Error("Signal payload must be valid JSON data");
  }

  if (serialized === undefined) {
    throw new Error("Signal payload must be valid JSON data");
  }

  if (Buffer.byteLength(serialized, "utf8") > 64 * 1024) {
    throw new Error("Signal payload exceeds the 64 KB limit");
  }

  return serialized;
}

export async function deliverSignal(
  runId: string,
  signalName: string,
  payload: unknown
) {
  if (
    typeof runId !== "string" ||
    runId.trim().length === 0
  ) {
    throw new Error("Invalid run ID");
  }

  if (
    typeof signalName !== "string" ||
    signalName.trim().length === 0 ||
    signalName.length > 128
  ) {
    throw new Error("Invalid signal name");
  }

  const serializedPayload = serializeSignalPayload(payload);
  const c = await pool.connect();

  try {
    await c.query("BEGIN");

    // Lock the run so concurrent signal deliveries cannot
    // both satisfy the waiting condition.
    const run = await c.query(
      `SELECT status, waiting_signal
       FROM engine.runs
       WHERE run_id = $1
       FOR UPDATE`,
      [runId]
    );

    if (run.rowCount === 0) {
      throw new Error("Run not found");
    }

    const current = run.rows[0];

    if (
      current.status !== "queued" ||
      current.waiting_signal !== signalName
    ) {
      throw new Error(
        "Run is not waiting for this signal"
      );
    }

    // Store the actual payload, not a nested wrapper.
    await c.query(
      `INSERT INTO engine.signals
       (run_id, signal_name, payload)
       VALUES ($1, $2, $3::jsonb)`,
      [runId, signalName, serializedPayload]
    );

    // Find the next durable history sequence.
    const sequence = await c.query(
      `SELECT COALESCE(MAX(seq), 0) + 1 AS next_seq
       FROM engine.history_events
       WHERE run_id = $1`,
      [runId]
    );

    const nextSeq = Number(sequence.rows[0].next_seq);

    // SignalReceived.payload is the actual signal data.
    // Do not wrap it again as { payload: payload }.
    await c.query(
      `INSERT INTO engine.history_events
       (run_id, seq, type, name, payload)
       VALUES ($1, $2, 'SignalReceived', $3, $4::jsonb)`,
      [
        runId,
        nextSeq,
        signalName,
        serializedPayload,
      ]
    );

    // Wake only the run that is still waiting for this signal.
    const updated = await c.query(
      `UPDATE engine.runs
       SET waiting_signal = NULL,
           status = 'queued',
           wake_at = now()
       WHERE run_id = $1
         AND status = 'queued'
         AND waiting_signal = $2`,
      [runId, signalName]
    );

    if (updated.rowCount !== 1) {
      throw new Error(
        "Signal delivery failed because the run state changed"
      );
    }

    await c.query("COMMIT");

    return {
      delivered: true,
      runId,
      signalName,
    };
  } catch (error) {
    await c.query("ROLLBACK");
    throw error;
  } finally {
    c.release();
  }
}
