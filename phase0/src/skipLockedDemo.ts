// Proves two workers never claim the same run (FOR UPDATE SKIP LOCKED).
import assert from "node:assert/strict";
import { connect } from "./db.js";

const CLAIM = `
  SELECT id, name FROM runs
  WHERE status = 'queued'
  ORDER BY id
  FOR UPDATE SKIP LOCKED
  LIMIT 1
`;

const worker1 = await connect();
const worker2 = await connect();

// BEGIN keeps the transaction (and the row lock) open until we ROLLBACK.
await worker1.query("BEGIN");
await worker2.query("BEGIN");

const row1 = (await worker1.query(CLAIM)).rows[0];
console.log("worker1 claimed:", row1, "(transaction still open, row locked)");

const row2 = (await worker2.query(CLAIM)).rows[0];
console.log("worker2 claimed:", row2, "(skipped the locked row, took the next one)");

assert.ok(row1 && row2, "need at least 2 queued runs - run: npm run reset");
assert.notEqual(row1.id, row2.id, "BUG: both workers got the same run!");
console.log("PASS: different runs, no double-claim.");

await worker1.query("ROLLBACK");
await worker2.query("ROLLBACK");
await worker1.end();
await worker2.end();

