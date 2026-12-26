
import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { readFileSync } from "node:fs";
import { setTimeout as sleep } from "node:timers/promises";
import { pool } from "../src/db.js";

const PORT = "3100";
const base = `http://localhost:${PORT}/v1/runs`;

const env = {
  ...process.env,
  PORT,
  LEASE_MS: "3000",
  STEP_DELAY_MS: "700",
};

const procs: ChildProcess[] = [];
let logs = "";

function start(file: string, extraEnv: Record<string, string> = {}) {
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

async function until(check: () => unknown, what: string) {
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

function waitForExit(p: ChildProcess): Promise<number | null> {
  return new Promise((resolve) => {
    if (p.exitCode !== null) {
      resolve(p.exitCode);
      return;
    }

    p.once("exit", (code) => resolve(code));
  });
}

try {
  // Apply schema.
  await pool.query(
    readFileSync(new URL("../src/schema.sql", import.meta.url), "utf8")
  );

  // Clean tables in foreign-key-safe order.
  await pool.query(`
    TRUNCATE TABLE
      engine.signals,
      engine.history_events,
      engine.effects,
      engine.runs
    RESTART IDENTITY CASCADE
  `);

  // Start API server.
  start("src/server.ts");
  await until(() => logs.includes("server on"), "server start");

  // --------------------------------------------------
  // PASS 1: Idempotent run creation.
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
  // PASS 2: Worker crash recovery and activity replay.
  // --------------------------------------------------

  const first = start("src/worker.ts");

  await until(
    () => logs.includes(`[execute] ${id}:4 notify_restaurant started`),
    "notify_restaurant started"
  );

  // Kill first worker during notify_restaurant.
  first.kill("SIGKILL");

  // Start replacement worker.
  const replacementWorker = start("src/worker.ts");

  await until(
    async () => (await get(`/${id}`)).status === "completed",
    "worker recovery and completion"
  );

  // Completed activities should not execute again.
  assert.equal(
    count(`[execute] ${id}:2 reserve_stock started`),
    1
  );

  assert.equal(
    count(`[execute] ${id}:3 charge_payment started`),
    1
  );

  // Interrupted activity must execute again.
  assert.equal(
    count(`[execute] ${id}:4 notify_restaurant started`),
    2
  );

  // All four effects must exist exactly once.
  const effects = await pool.query(
    `SELECT action, COUNT(*)::int AS count
     FROM engine.effects
     GROUP BY action`
  );

  assert.equal(effects.rowCount, 4);

  for (const row of effects.rows) {
    assert.equal(row.count, 1, `duplicate effect: ${row.action}`);
  }

  assert.equal((await get(`/${id}/history`)).length, 6);

  console.log(
    "PASS 2: killed worker, run resumed, completed activities replayed, 4 effects"
  );

  // --------------------------------------------------
  // PASS 3: Permanent failure must not retry.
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

  // Allow time for any accidental retry.
  await sleep(1500);

  const badRun = await get(`/${bad}`);

  assert.equal(badRun.status, "failed");

  assert.ok(
    logs.includes(`[REVIVE] Permanent failure in run ${bad}: card declined`),
    "PermanentError was not logged"
  );

  console.log("PASS 3: declined card fails once, no retries");

  // --------------------------------------------------
  // PASS 4: Nondeterminism must pause the run.
  // --------------------------------------------------

  const oddResult = await pool.query(
    `INSERT INTO engine.runs
       (workflow_name, input, status)
     VALUES ('order', '{}', 'paused')
     RETURNING run_id`
  );

  const odd = oddResult.rows[0].run_id;

  // Insert history that disagrees with the current workflow.
  await pool.query(
    `INSERT INTO engine.history_events
       (run_id, seq, type, name, payload)
     VALUES ($1, 1, 'ActivityCompleted', 'old_step', 'null')`,
    [odd]
  );

  // Queue the run so the worker processes it.
  await pool.query(
    `UPDATE engine.runs
     SET status = 'queued'
     WHERE run_id = $1`,
    [odd]
  );

  // Wait until the worker detects nondeterminism and pauses the run.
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
  // PASS 5: Invalid requests.
  // --------------------------------------------------

  assert.equal((await fetch(`${base}/nope`)).status, 404);

  assert.equal((await post({})).status, 400);

  console.log("PASS 5: bad requests rejected");

  // --------------------------------------------------
  // PASS 6: Saga compensation in reverse order.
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
  // PASS 7: Saga compensation crash recovery.
  // --------------------------------------------------

  // Stop the existing worker to ensure the crash test worker
  // is the only worker processing the new Saga.
  replacementWorker.kill("SIGKILL");

  const crashSagaResponse = await post({
    name: "saga_crash_demo",
  });

  const crashSagaId = ((await crashSagaResponse.json()) as any).run_id;

  // Start a worker that crashes during inventory compensation.
  const crashWorker = start("src/worker.ts", {
    SAGA_CRASH_ACTION: "compensate_inventory",
  });

  await until(
    () =>
      logs.includes(
        `[PASS 7] Simulating worker crash during compensate_inventory`
      ),
    "worker crash during inventory compensation"
  );

  // Confirm the worker actually exited.
  const crashExitCode = await waitForExit(crashWorker);

  assert.notEqual(
    crashExitCode,
    0,
    "crash worker should exit with a non-zero code"
  );

  console.log("PASS 7: worker crashed during Saga compensation");

  // Allow the old worker's lease to expire.
  await sleep(3500);

  // Start replacement worker without crash injection.
  start("src/worker.ts");

  // Saga should recover and finish compensating.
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
    "PASS 7: Saga compensation recovered after worker crash without duplicate effects"
  );

  console.log("\nALL TESTS PASSED");
} finally {
  for (const p of procs) {
    p.kill("SIGKILL");
  }

  await pool.end();
}
