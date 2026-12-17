import { setTimeout as sleep } from "node:timers/promises";
import { execute, NonDeterminismError } from "./sdk.js";
import { claim, heartbeat, pause } from "./store.js";
import { workflows } from "./workflows.js";

const id = `worker-${process.pid}`;
const leaseMs = Number(process.env.LEASE_MS ?? 30000);
console.log(`${id} started`);

for (;;) {
  try {
    const run = await claim(id, Object.keys(workflows), leaseMs);
    if (!run) { await sleep(500); continue; }
    const beat = setInterval(() => heartbeat(run, leaseMs).catch((e) => console.error(e.message)), leaseMs / 3);
    try {
      await execute(run, workflows[run.workflow_name]);
    } catch (e) {
      if (e instanceof NonDeterminismError) await pause(run, e.message);
      throw e;
    } finally {
      clearInterval(beat);
    }
  } catch (e) {
    console.error(`${id}:`, e instanceof Error ? e.message : e);
    await sleep(1000);
  }
}

