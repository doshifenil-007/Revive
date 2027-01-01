
import "dotenv/config";

import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { readFileSync } from "node:fs";
import { setTimeout as sleep } from "node:timers/promises";

// --------------------------------------------------
// TEST DATABASE CONFIGURATION
// Declare each variable exactly once.
// Set DB environment BEFORE importing the pool.
// --------------------------------------------------

const TEST_DB_NAME = "revive_test";
const TEST_DB_USER = process.env.TEST_DB_USER;
const TEST_DB_PASSWORD = process.env.TEST_DB_PASSWORD;

if (!TEST_DB_USER || !TEST_DB_PASSWORD) {
  throw new Error(
    "Missing TEST_DB_USER or TEST_DB_PASSWORD in engine/.env"
  );
}

process.env.DB_HOST = process.env.TEST_DB_HOST || "127.0.0.1";
process.env.DB_PORT = process.env.TEST_DB_PORT || "5432";
process.env.DB_NAME = TEST_DB_NAME;
process.env.DB_USER = TEST_DB_USER;
process.env.DB_PASSWORD = TEST_DB_PASSWORD;

const { pool } = await import("../src/db.js");
const { deliverSignal } = await import("../src/store.js");
// --------------------------------------------------
// TEST CONFIGURATION
// --------------------------------------------------

const PORT = "3100";
const base = `http://localhost:${PORT}/v1/runs`;

const env = {
  ...process.env,
  DB_HOST: process.env.DB_HOST,
  DB_PORT: process.env.DB_PORT,
  DB_NAME: TEST_DB_NAME,
  DB_USER: TEST_DB_USER,
  DB_PASSWORD: TEST_DB_PASSWORD,
  TEST_DB_NAME,
  TEST_DB_USER,
  TEST_DB_PASSWORD,
  PORT,
  LEASE_MS: "3000",
  STEP_DELAY_MS: "700",
};

const procs: ChildProcess[] = [];
let logs = "";

function start(
  file: string,
  extraEnv: Record<string, string> = {}
) {
  const p = spawn(process.execPath, ["--import", "tsx", file], {
    env: {
      ...env,
      ...extraEnv,
    },
  });

  p.stdout.on("data", (d) => (logs += d.toString()));
  p.stderr.on("data", (d) => (logs += d.toString()));

  procs.push(p);
  return p;
}

async function until(
  check: () => unknown,
  what: string
) {
  for (let i = 0; i < 300; i++) {
    if (await check()) return;
    await sleep(100);
  }

  throw new Error(`timed out: ${what}\n${logs}`);
}

const post = (body: object) =>
  fetch(base, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });

const get = async (path: string) =>
  (await fetch(base + path)).json() as Promise<any>;

const count = (s: string) => logs.split(s).length - 1;

function waitForExit(
  p: ChildProcess
): Promise<number | null> {
  return new Promise((resolve) => {
    if (p.exitCode !== null) {
      resolve(p.exitCode);
      return;
    }

    p.once("exit", (code) => resolve(code));
  });
}

try {
  // --------------------------------------------------
  // DATABASE SAFETY CHECK
  // --------------------------------------------------

  const safetyCheck = await pool.query(`
    SELECT
      current_database() AS database_name,
      current_user AS username,
      rol.rolsuper AS superuser,
      pg_catalog.pg_get_userbyid(db.datdba) AS database_owner
    FROM pg_roles rol
    JOIN pg_database db
      ON db.datname = current_database()
    WHERE rol.rolname = current_user
  `);

  const dbInfo = safetyCheck.rows[0];

  if (!dbInfo) {
    throw new Error(
      "Unable to verify PostgreSQL database identity."
    );
  }

  console.log("Configured test DB:", process.env.DB_NAME);
  console.log("Configured test user:", process.env.DB_USER);
  console.log("Test DB expected: revive_test");
  if (dbInfo.database_name !== TEST_DB_NAME) {
    throw new Error(
      `Unsafe database "${dbInfo.database_name}". ` +
      `E2E tests require "${TEST_DB_NAME}".`
    );
  }

  if (dbInfo.superuser === true) {
    throw new Error(
      `Unsafe PostgreSQL role "${dbInfo.username}". ` +
      "E2E tests must not run as a superuser."
    );
  }

  if (dbInfo.database_owner !== TEST_DB_USER) {
    throw new Error(
      `Database owner mismatch. Expected "${TEST_DB_USER}", ` +
      `got "${dbInfo.database_owner}".`
    );
  }

  console.log(
    `E2E safety check passed: database=${dbInfo.database_name}, ` +
    `user=${dbInfo.username}`
  );

  // --------------------------------------------------
  // APPLY SCHEMA AND CLEAN TEST DATA
  // --------------------------------------------------

  await pool.query(
    readFileSync(
      new URL("../src/schema.sql", import.meta.url),
      "utf8"
    )
  );

  await pool.query(`
    TRUNCATE TABLE
      engine.signals,
      engine.history_events,
      engine.effects,
      engine.runs
    RESTART IDENTITY CASCADE
  `);

  // --------------------------------------------------
  // START API SERVER
  // --------------------------------------------------

  start("src/server.ts");

  await until(
    () => logs.includes("server on"),
    "server start"
  );

  // --------------------------------------------------
  // PASS 1: IDEMPOTENT RUN CREATION
  // --------------------------------------------------

  const a = await post({
    name: "order",
    idempotencyKey: "order-1",
  });

  const b = await post({
    name: "order",
    idempotencyKey: "order-1",
  });

  const id = ((await a.json()) as any).run_id;

  assert.deepEqual(
    [a.status, b.status, ((await b.json()) as any).run_id],
    [201, 200, id]
  );

  console.log("PASS 1: same key gives one run");

  // --------------------------------------------------
  // PASS 2: WORKER CRASH RECOVERY AND ACTIVITY REPLAY
  // --------------------------------------------------

  const first = start("src/worker.ts");

  await until(
    () => logs.includes(
      `[execute] ${id}:4 notify_restaurant started`
    ),
    "notify_restaurant started"
  );

  first.kill("SIGKILL");

  const replacementWorker = start("src/worker.ts");

  await until(
    async () => (await get(`/${id}`)).status === "completed",
    "worker recovery and completion"
  );

  assert.equal(
    count(`[execute] ${id}:2 reserve_stock started`),
    1
  );

  assert.equal(
    count(`[execute] ${id}:3 charge_payment started`),
    1
  );

  assert.equal(
    count(`[execute] ${id}:4 notify_restaurant started`),
    2
  );

  const effects = await pool.query(
    `SELECT action, COUNT(*)::int AS count
     FROM engine.effects
     GROUP BY action`
  );

  assert.equal(effects.rowCount, 4);

  for (const row of effects.rows) {
    assert.equal(
      row.count,
      1,
      `duplicate effect: ${row.action}`
    );
  }

  assert.equal((await get(`/${id}/history`)).length, 6);

  console.log(
    "PASS 2: killed worker, run resumed, completed activities replayed, 4 effects"
  );

  // --------------------------------------------------
  // PASS 3: PERMANENT FAILURE MUST NOT RETRY
  // --------------------------------------------------

  const badResponse = await post({
    name: "order",
    input: { declineCard: true },
  });

  const bad = ((await badResponse.json()) as any).run_id;

  await until(
    async () => (await get(`/${bad}`)).status === "failed",
    "permanent failure"
  );

  await sleep(1500);

  const badRun = await get(`/${bad}`);

  assert.equal(badRun.status, "failed");

  assert.ok(
    logs.includes(
      `[REVIVE] Permanent failure in run ${bad}: card declined`
    ),
    "PermanentError was not logged"
  );

  console.log("PASS 3: declined card fails once, no retries");

  // --------------------------------------------------
  // PASS 4: NONDETERMINISM MUST PAUSE THE RUN
  // --------------------------------------------------

  const oddResult = await pool.query(
    `INSERT INTO engine.runs
       (workflow_name, input, status)
     VALUES ('order', '{}', 'paused')
     RETURNING run_id`
  );

  const odd = oddResult.rows[0].run_id;

  await pool.query(
    `INSERT INTO engine.history_events
       (run_id, seq, type, name, payload)
     VALUES ($1, 1, 'ActivityCompleted', 'old_step', 'null')`,
    [odd]
  );

  await pool.query(
    `UPDATE engine.runs
     SET status = 'queued'
     WHERE run_id = $1`,
    [odd]
  );

  await until(
    async () => {
      const run = await get(`/${odd}`);

      return (
        run.status === "paused" &&
        logs.includes(
          `Expected activity "old_step" but got "reserve_stock"`
        )
      );
    },
    "nondeterminism detection and pause"
  );

  console.log("PASS 4: non-determinism detected, run paused");

  // --------------------------------------------------
  // PASS 5: INVALID REQUESTS
  // --------------------------------------------------

  assert.equal((await fetch(`${base}/nope`)).status, 404);
  assert.equal((await post({})).status, 400);
  assert.equal((await post({ name: "unknown_workflow" })).status, 400);

  console.log("PASS 5: bad requests rejected");

  // --------------------------------------------------
  // PASS 6: SAGA COMPENSATION IN REVERSE ORDER
  // --------------------------------------------------

  const sagaResponse = await post({
    name: "saga_demo",
  });

  const sagaId = ((await sagaResponse.json()) as any).run_id;

  await until(
    async () => (await get(`/${sagaId}`)).status === "failed",
    "saga failure and compensation"
  );

  const sagaEffects = await pool.query(
    `SELECT action
     FROM engine.effects
     WHERE idempotency_key LIKE $1`,
    [`${sagaId}%`]
  );

  const sagaActions = sagaEffects.rows.map(
    (row) => row.action
  );

  assert.deepEqual(
    sagaActions.sort(),
    [
      "authorize_payment",
      "compensate_inventory",
      "compensate_payment",
      "reserve_inventory",
    ].sort()
  );

  const sagaHistory = await get(`/${sagaId}/history`);

  const compensationEvents = sagaHistory
    .filter(
      (event: any) =>
        event.type === "CompensationCompleted"
    )
    .map((event: any) => event.name);

  assert.deepEqual(
    compensationEvents,
    ["authorize_payment", "reserve_inventory"]
  );

  assert.equal(
    (await get(`/${sagaId}`)).status,
    "failed"
  );

  console.log(
    "PASS 6: Saga compensates in reverse order and fails permanently"
  );

  // --------------------------------------------------
  // PASS 7: SAGA COMPENSATION CRASH RECOVERY
  // --------------------------------------------------

  replacementWorker.kill("SIGKILL");

  const crashSagaResponse = await post({
    name: "saga_crash_demo",
  });

  const crashSagaId =
    ((await crashSagaResponse.json()) as any).run_id;

  const crashWorker = start("src/worker.ts", {
    REVIVE_ENABLE_TEST_FAULTS: "true",
    SAGA_CRASH_ACTION: "compensate_inventory",
  });

  await until(
    () =>
      logs.includes(
        `[PASS 7] Simulating worker crash during compensate_inventory`
      ),
    "worker crash during inventory compensation"
  );

  const crashExitCode = await waitForExit(crashWorker);

  assert.notEqual(
    crashExitCode,
    0,
    "crash worker should exit with a non-zero code"
  );

  console.log(
    "PASS 7: worker crash simulated during Saga compensation"
  );

  await sleep(3500);

  start("src/worker.ts");

  await until(
    async () => (await get(`/${crashSagaId}`)).status === "failed",
    "Saga compensation recovery"
  );

  const recoveredEffects = await pool.query(
    `SELECT action, COUNT(*)::int AS count
     FROM engine.effects
     WHERE idempotency_key LIKE $1
     GROUP BY action`,
    [`${crashSagaId}%`]
  );

  const recoveredActions = recoveredEffects.rows.map(
    (row) => row.action
  );

  assert.deepEqual(
    recoveredActions.sort(),
    [
      "reserve_inventory",
      "authorize_payment",
      "compensate_payment",
      "compensate_inventory",
    ].sort()
  );

  for (const row of recoveredEffects.rows) {
    assert.equal(
      row.count,
      1,
      `duplicate Saga effect after recovery: ${row.action}`
    );
  }

  const recoveredHistory = await get(`/${crashSagaId}/history`);

  const recoveredCompensations = recoveredHistory
    .filter(
      (event: any) =>
        event.type === "CompensationCompleted"
    )
    .map((event: any) => event.name);

  assert.deepEqual(
    recoveredCompensations,
    ["authorize_payment", "reserve_inventory"]
  );

  assert.equal(
    (await get(`/${crashSagaId}`)).status,
    "failed"
  );

  console.log(
    "PASS 7 COMPLETE: Saga compensation recovered after worker crash without duplicate effects"
  );

  // --------------------------------------------------
  // PASS 8: TRANSIENT RETRY RECOVERY
  // --------------------------------------------------

  const retryResponse = await post({
    name: "retry_demo",
    input: { failCount: 2 },
  });

  assert.equal(retryResponse.status, 201);

  const retryId = ((await retryResponse.json()) as any).run_id;

  await until(
    async () => (await get(`/${retryId}`)).status === "completed",
    "retry demo recovery"
  );

  const retryCounter = await pool.query(
    `SELECT action
     FROM engine.effects
     WHERE idempotency_key = $1`,
    [`${retryId}:2:retry-demo-counter`]
  );

  assert.equal(
    retryCounter.rows[0]?.action,
    "3",
    "retry demo should fail twice and succeed on attempt three"
  );

  const retryEffect = await pool.query(
    `SELECT COUNT(*)::int AS count
     FROM engine.effects
     WHERE idempotency_key = $1`,
    [`${retryId}:2`]
  );

  assert.equal(
    retryEffect.rows[0].count,
    1,
    "successful retry activity should create exactly one effect"
  );

  console.log(
    "PASS 8: transient failures recovered after two retries"
  );

  // --------------------------------------------------
  // PASS 9: MAX RETRY EXHAUSTION
  // --------------------------------------------------

  const exhaustedResponse = await post({
    name: "retry_demo",
    input: { failCount: 5},
  });

  assert.equal(exhaustedResponse.status, 201);

  const exhaustedId =
    ((await exhaustedResponse.json()) as any).run_id;

  const budgetResult = await pool.query(
    `SELECT max_attempts
     FROM engine.runs
     WHERE run_id = $1`,
    [exhaustedId]
  );

  const retryBudget = Number(
    budgetResult.rows[0]?.max_attempts
  );

  assert.ok(
    Number.isInteger(retryBudget) && retryBudget > 0,
    "retry budget must be a positive integer"
  );

  await until(
    async () => (await get(`/${exhaustedId}`)).status === "dead",
    "retry exhaustion"
  );

  const exhaustedCounter = await pool.query(
    `SELECT action
     FROM engine.effects
     WHERE idempotency_key = $1`,
    [`${exhaustedId}:2:retry-demo-counter`]
  );

  assert.equal(
    exhaustedCounter.rows[0]?.action,
    String(retryBudget),
    `exhausted run should execute exactly ${retryBudget} attempts`
  );

  const exhaustedEffect = await pool.query(
    `SELECT COUNT(*)::int AS count
     FROM engine.effects
     WHERE idempotency_key = $1`,
    [`${exhaustedId}:2`]
  );

  assert.equal(
    exhaustedEffect.rows[0].count,
    0,
    "exhausted retry activity must not produce a success effect"
  );

  console.log(
    `PASS 9: retry budget exhausted after ${retryBudget} attempts; run marked dead`
  );

  // --------------------------------------------------
  // PASS 10: SIGNAL DELIVERY AND REPLAY
  // --------------------------------------------------

  const signalResponse = await post({
    name: "signal_demo",
  });

  assert.equal(signalResponse.status, 201);

  const signalId =
    ((await signalResponse.json()) as any).run_id;

  await until(
    async () => {
      const result = await pool.query(
        `SELECT status, waiting_signal
         FROM engine.runs
         WHERE run_id = $1`,
        [signalId]
      );

      return (
        result.rows[0]?.status === "queued" &&
        result.rows[0]?.waiting_signal === "restaurant_approval"
      );
    },
    "workflow waiting for restaurant approval"
  );

  const approvalPayload = {
    approved: true,
    message: "Restaurant accepted the order",
  };

  await deliverSignal(
    signalId,
    "restaurant_approval",
    approvalPayload
  );

  const storedSignal = await pool.query(
    `SELECT payload
     FROM engine.signals
     WHERE run_id = $1
       AND signal_name = $2`,
    [signalId, "restaurant_approval"]
  );

  assert.deepEqual(
    storedSignal.rows[0]?.payload,
    approvalPayload,
    "signal payload must be stored without an extra wrapper"
  );

  const signalHistory = await pool.query(
    `SELECT payload
     FROM engine.history_events
     WHERE run_id = $1
       AND type = 'SignalReceived'
       AND name = $2`,
    [signalId, "restaurant_approval"]
  );

  assert.deepEqual(
    signalHistory.rows[0]?.payload,
    approvalPayload,
    "signal history payload must match delivered payload"
  );

  await until(
    async () => (await get(`/${signalId}`)).status === "completed",
    "signal workflow completion"
  );

  const completedSignalRun = await get(`/${signalId}`);

  assert.deepEqual(
    completedSignalRun.result?.approval,
    approvalPayload,
    "workflow must receive the original signal payload"
  );

  const signalCount = await pool.query(
    `SELECT COUNT(*)::int AS count
     FROM engine.signals
     WHERE run_id = $1
       AND signal_name = $2`,
    [signalId, "restaurant_approval"]
  );

  assert.equal(
    signalCount.rows[0].count,
    1,
    "signal must be delivered exactly once"
  );

  const receivedEventCount = await pool.query(
    `SELECT COUNT(*)::int AS count
     FROM engine.history_events
     WHERE run_id = $1
       AND type = 'SignalReceived'
       AND name = $2`,
    [signalId, "restaurant_approval"]
  );

  assert.equal(
    receivedEventCount.rows[0].count,
    1,
    "signal history must contain exactly one received event"
  );

  console.log(
    "PASS 10: signal delivered, replayed, and workflow completed with correct payload"
  );

  console.log("\nALL TESTS PASSED");
} finally {
  for (const p of procs) {
    if (!p.killed && p.exitCode === null) {
      p.kill("SIGKILL");
    }
  }

  await pool.end();
}
