/*
  Toy durable workflow. One file, no framework.

  npm run toy -- order-1                          normal run (or resume)
  npm run toy -- order-1 --crash-after-save 2     die right AFTER step 2 is saved
  npm run toy -- order-2 --crash-before-save 2    die AFTER step 2's side effect, BEFORE saving it
  npm run toy -- order-1 --show                   print how many times each step REALLY executed
*/
import { parseArgs } from "node:util";
import type { Client } from "pg";
import { connect } from "./db.js";

const { values, positionals } = parseArgs({
  allowPositionals: true,
  options: {
    "crash-after-save": { type: "string" },
    "crash-before-save": { type: "string" },
    show: { type: "boolean", default: false },
  },
});

const runId = positionals[0] ?? "order-1";
const crashAfterSave = values["crash-after-save"] ? Number(values["crash-after-save"]) : null;
const crashBeforeSave = values["crash-before-save"] ? Number(values["crash-before-save"]) : null;

for (const [flag, v] of [["crash-after-save", crashAfterSave], ["crash-before-save", crashBeforeSave]] as const) {
  if (v !== null && !Number.isInteger(v)) {
    console.error(`--${flag} must be an integer`);
    process.exit(2);
  }
}

// Simulates kill -9: print the message, then die without cleanup.
function crash(message: string): Promise<never> {
  process.stdout.write(message + "\n", () => process.exit(1));
  return new Promise<never>(() => {}); // never resolves; the process exits first
}

async function runStep<T>(
  db: Client,
  seq: number,
  name: string,
  fn: () => Promise<T> | T,
): Promise<T> {
  const saved = await db.query("SELECT result FROM steps WHERE run_id = $1 AND seq = $2", [runId, seq]);
  if (saved.rows.length > 0) {
    // saved earlier -> REPLAY
    console.log(`[replay ] step ${seq} ${name} -> ${JSON.stringify(saved.rows[0].result)}`);
    return saved.rows[0].result as T;
  }

  console.log(`[execute] step ${seq} ${name}`); // not saved -> do it for real
  const result = await fn();
  // the fake outside world records that the real effect happened
  await db.query("INSERT INTO side_effects (run_id, seq, name) VALUES ($1, $2, $3)", [runId, seq, name]);

  if (crashBeforeSave === seq) await crash(`!!! CRASH: step ${seq} executed but NOT saved`);

  await db.query(
    "INSERT INTO steps (run_id, seq, name, result) VALUES ($1, $2, $3, $4::jsonb)",
    [runId, seq, name, JSON.stringify(result)],
  );

  if (crashAfterSave === seq) await crash(`!!! CRASH: step ${seq} saved, dying now`);
  return result;
}

async function workflow(db: Client): Promise<void> {
  await runStep(db, 1, "reserve_stock", () => ({ ok: true }));
  await runStep(db, 2, "charge_payment", () => ({ charged: 500 }));
  await runStep(db, 3, "send_email", () => ({ sent: true }));
  console.log("DONE");
}

async function show(db: Client): Promise<void> {
  const { rows } = await db.query(
    "SELECT seq, name, COUNT(*) AS n FROM side_effects WHERE run_id = $1 GROUP BY seq, name ORDER BY seq",
    [runId],
  );
  console.log(`Real executions for ${runId}:`);
  for (const r of rows) {
    const n = Number(r.n); // COUNT(*) comes back as a string from pg
    const flag = n > 1 ? "   <-- DUPLICATE (this is why idempotency keys exist)" : "";
    console.log(`  step ${r.seq} ${r.name}: ${n}x${flag}`);
  }
}

const db = await connect();
if (values.show) await show(db);
else await workflow(db);
await db.end();

