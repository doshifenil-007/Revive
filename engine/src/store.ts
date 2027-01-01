import { pool } from "./db.js";

const UUID =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export interface Run {
  run_id: string;
  workflow_name: string;
  input: unknown;
  lease_token: string;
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

export class InvalidInputError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "InvalidInputError";
  }
}

export class SignalValidationError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "SignalValidationError";
  }
}

export class SignalPayloadTooLargeError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "SignalPayloadTooLargeError";
  }
}

export class SignalNotFoundError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "SignalNotFoundError";
  }
}

export class SignalConflictError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "SignalConflictError";
  }
}

function serializeJsonValue(value: unknown, label: string): string {
  let serialized: string | undefined;

  try {
    serialized = JSON.stringify(value);
  } catch {
    throw new InvalidInputError(`${label} must be valid JSON data`);
  }

  if (serialized === undefined) {
    throw new InvalidInputError(`${label} must be valid JSON data`);
  }

  return serialized;
}

// Create a workflow run and its WorkflowStarted history event atomically.
export async function createRun(
  name: string,
  input: unknown,
  key: string | null
) {
  const serializedInput = serializeJsonValue(input, "Run input");
  const serializedStarted = serializeJsonValue({ input }, "WorkflowStarted payload");
  const c = await pool.connect();

  try {
    await c.query("BEGIN");

    const made = await c.query(
      `INSERT INTO engine.runs (workflow_name, input, idempotency_key)
       VALUES ($1, $2::jsonb, $3)
       ON CONFLICT (idempotency_key) DO NOTHING
       RETURNING *`,
      [name, serializedInput, key]
    );

    if (made.rows[0]) {
      const run = made.rows[0];

      await c.query(
        `INSERT INTO engine.history_events
         (run_id, seq, type, name, payload)
         VALUES ($1, 1, 'WorkflowStarted', $2, $3::jsonb)`,
        [run.run_id, name, serializedStarted]
      );

      await c.query("COMMIT");

      return { run, created: true };
    }

    if (key === null) {
      throw new Error("Run creation failed unexpectedly");
    }

    const old = await c.query(
      "SELECT * FROM engine.runs WHERE idempotency_key = $1",
      [key]
    );

    await c.query("COMMIT");

    if (!old.rows[0]) {
      throw new Error("Idempotent run could not be found");
    }

    return { run: old.rows[0], created: false };
  } catch (e) {
    await c.query("ROLLBACK").catch(() => {});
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
  if (!Number.isFinite(leaseMs) || leaseMs <= 0) {
    throw new Error("leaseMs must be a positive finite number");
  }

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
  if (!Number.isFinite(leaseMs) || leaseMs <= 0) {
    throw new Error("leaseMs must be a positive finite number");
  }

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
// Clean durable suspension does not consume a failure retry attempt.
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
        JSON.stringify(event.payload ?? null),
      ]
    );

    await c.query(
      `UPDATE engine.runs
       SET status = 'queued',
           wake_at = $3,
           attempts = GREATEST(attempts - 1, 0),
           lease_owner = NULL,
           lease_expires_at = NULL
       WHERE run_id = $1
         AND lease_token = $2
         AND status = 'running'`,
      [run.run_id, run.lease_token, wakeAt]
    );

    await c.query("COMMIT");
  } catch (e) {
    await c.query("ROLLBACK").catch(() => {});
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
        JSON.stringify(event.payload ?? null),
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
           AND lease_token = $5
           AND status = 'running'`,
        [
          run.run_id,
          finish.status,
          JSON.stringify(finish.result ?? null),
          JSON.stringify(finish.error ?? null),
          run.lease_token,
        ]
      );
    }

    await c.query("COMMIT");
  } catch (e) {
    await c.query("ROLLBACK").catch(() => {});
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

    // Exponential delay: 1s, 2s, 4s, 8s ... capped to avoid floating-point overflow.
    const exponent = Math.min(Math.max(0, attempts - 1), 50);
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
        wakeAt,
      ]
    );

    await c.query("COMMIT");

    console.log(
      `[RETRY] Run ${run.run_id} retry ${attempts}/${maxAttempts} scheduled in ${Math.round(actualDelay)}ms`
    );
  } catch (e) {
    await c.query("ROLLBACK").catch(() => {});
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

// Durably suspend a run waiting for a named signal.
// Clean durable suspension does not consume a failure retry attempt.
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
        JSON.stringify(event.payload ?? null),
      ]
    );

    await c.query(
      `UPDATE engine.runs
       SET status = 'queued',
           waiting_signal = $3,
           wake_at = NULL,
           attempts = GREATEST(attempts - 1, 0),
           lease_owner = NULL,
           lease_expires_at = NULL
       WHERE run_id = $1
         AND lease_token = $2
         AND status = 'running'`,
      [run.run_id, run.lease_token, signalName]
    );

    await c.query("COMMIT");
  } catch (e) {
    await c.query("ROLLBACK").catch(() => {});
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
    throw new SignalValidationError("Signal payload must be valid JSON data");
  }

  if (serialized === undefined) {
    throw new SignalValidationError("Signal payload must be valid JSON data");
  }

  if (Buffer.byteLength(serialized, "utf8") > 64 * 1024) {
    throw new SignalPayloadTooLargeError("Signal payload exceeds the 64 KB limit");
  }

  return serialized;
}

export async function deliverSignal(
  runId: string,
  signalName: string,
  payload: unknown
) {
  if (typeof runId !== "string" || !UUID.test(runId)) {
    throw new SignalValidationError("Invalid run ID");
  }

  if (
    typeof signalName !== "string" ||
    signalName.trim().length === 0 ||
    signalName.length > 128
  ) {
    throw new SignalValidationError("Invalid signal name");
  }

  const trimmedName = signalName.trim();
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
      throw new SignalNotFoundError("Run not found");
    }

    const current = run.rows[0];

    if (
      current.status !== "queued" ||
      current.waiting_signal !== trimmedName
    ) {
      throw new SignalConflictError(
        "Run is not waiting for this signal"
      );
    }

    // Store the actual payload, not a nested wrapper.
    try {
      await c.query(
        `INSERT INTO engine.signals
         (run_id, signal_name, payload)
         VALUES ($1, $2, $3::jsonb)`,
        [runId, trimmedName, serializedPayload]
      );
    } catch (insertError: any) {
      if (insertError?.code === "23505") {
        throw new SignalConflictError("Signal has already been delivered");
      }
      throw insertError;
    }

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
        trimmedName,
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
      [runId, trimmedName]
    );

    if (updated.rowCount !== 1) {
      throw new SignalConflictError(
        "Signal delivery failed because the run state changed"
      );
    }

    await c.query("COMMIT");

    return {
      delivered: true,
      runId,
      signalName: trimmedName,
    };
  } catch (error) {
    await c.query("ROLLBACK").catch(() => {});
    throw error;
  } finally {
    c.release();
  }
}
