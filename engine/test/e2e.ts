// Real processes, real database. Clears only the "engine" schema tables.
import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { readFileSync } from "node:fs";
import { setTimeout as sleep } from "node:timers/promises";
import { pool } from "../src/db.js";

const PORT = "3100";
const base = `http://localhost:${PORT}/v1/runs`;
const env = { ...process.env, PORT, LEASE_MS: "3000", STEP_DELAY_MS: "700" };
const procs: ChildProcess[] = [];
let logs = "";

function start(file: string) {
  const p = spawn(process.execPath, ["--import", "tsx", file], { env });
  p.stdout.on("data", (d) => (logs += d));
  p.stderr.on("data", (d) => (logs += d));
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
  fetch(base, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
const get = async (path: string) => (await fetch(base + path)).json() as Promise<any>;
const count = (s: string) => logs.split(s).length - 1;

try {
  await pool.query(readFileSync(new URL("../src/schema.sql", import.meta.url), "utf8"));
  await pool.query("TRUNCATE engine.history_events, engine.effects, engine.runs");
  start("src/server.ts");
  await until(() => logs.includes("server on"), "server start");

  // 1. idempotent start
  const a = await post({ name: "order", idempotencyKey: "order-1" });
  const b = await post({ name: "order", idempotencyKey: "order-1" });
  const id = ((await a.json()) as any).run_id;
  assert.deepEqual([a.status, b.status, ((await b.json()) as any).run_id], [201, 200, id]);
  console.log("PASS 1: same key gives one run");

  // 2. kill -9 during step 3, a second worker finishes
  const first = start("src/worker.ts");
  await until(() => logs.includes(`${id} step 3`), "step 3");
  first.kill("SIGKILL");
  start("src/worker.ts");
  await until(async () => (await get(`/${id}`)).status === "completed", "resume");
  assert.equal(count(`[execute] ${id} step 1 `), 1);
  assert.equal(count(`[execute] ${id} step 2 `), 1);
  assert.equal(count(`[replay ] ${id} step 2 `), 1);
  assert.equal((await pool.query("SELECT * FROM engine.effects")).rowCount, 4);
  assert.equal((await get(`/${id}/history`)).length, 6);
  console.log("PASS 2: killed worker, run resumed, 4 effects, finished steps not re-run");

  // 3. permanent error: no retry, run fails
  const bad = ((await (await post({ name: "order", input: { declineCard: true } })).json()) as any).run_id;
  await until(async () => (await get(`/${bad}`)).status === "failed", "failed run");
  assert.equal(count(`[execute] ${bad} step 2 `), 1);
  console.log("PASS 3: declined card fails once, no retries");

  // 4. history that disagrees with the code pauses the run
  const odd = (await pool.query(
    "INSERT INTO engine.runs (workflow_name, input, status) VALUES ('order','{}','paused') RETURNING run_id")).rows[0].run_id;
  await pool.query(
    "INSERT INTO engine.history_events (run_id, seq, type, name, payload) VALUES ($1,1,'ActivityCompleted','old_step','null')", [odd]);
  await pool.query("UPDATE engine.runs SET status = 'queued' WHERE run_id = $1", [odd]);
  await until(async () => logs.includes("history has old_step") && (await get(`/${odd}`)).status === "paused", "pause");
  console.log("PASS 4: non-determinism detected, run paused");

  assert.equal((await fetch(`${base}/nope`)).status, 404);
  assert.equal((await post({})).status, 400);
  console.log("PASS 5: bad requests rejected\nALL TESTS PASSED");
} finally {
  for (const p of procs) p.kill("SIGKILL");
  await pool.end();
}

