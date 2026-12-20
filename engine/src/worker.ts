
import { setTimeout as sleep } from "node:timers/promises";
import {
  execute,
  NonDeterminismError,
  PermanentError
} from "./sdk.js";
import {
  claim,
  heartbeat,
  pause,
  retry,
  LeaseLostError
} from "./store.js";
import { workflows } from "./workflows.js";

const id = `worker-${process.pid}`;
const leaseMs = Number(process.env.LEASE_MS ?? 30000);

console.log(`${id} started`);

for (;;) {
  try {
    const run = await claim(id, Object.keys(workflows), leaseMs);

    if (!run) {
      await sleep(500);
      continue;
    }

    let leaseLost = false;

    const beat = setInterval(() => {
      heartbeat(run, leaseMs).catch((e) => {
        leaseLost = true;

        console.error(
          `${id}: heartbeat failed for ${run.run_id}:`,
          e instanceof Error ? e.message : e
        );
      });
    }, Math.max(1000, Math.floor(leaseMs / 3)));

    try {
      await execute(run, workflows[run.workflow_name]);
    } catch (e) {
     if (e instanceof NonDeterminismError) {
  await pause(run, e.message);
  console.error(`${id}: ${e.message}; run paused due to non-determinism`);
}
 else if (e instanceof LeaseLostError || leaseLost) {
        // A newer worker may own this run.
        // Never retry or finish it using a stale lease.
        console.error(`${id}: abandoned run ${run.run_id}; lease lost`);
      } else if (e instanceof PermanentError) {
        // Normally handled inside execute().
        console.error(`${id}: permanent failure: ${e.message}`);
      } else {
        const message = e instanceof Error ? e.message : String(e);

        try {
          await retry(run, message);
          console.error(`${id}: run ${run.run_id} queued for retry`);
        } catch (retryError) {
          if (retryError instanceof LeaseLostError) {
            console.error(`${id}: cannot retry ${run.run_id}; lease lost`);
          } else {
            throw retryError;
          }
        }
      }
    } finally {
      clearInterval(beat);
    }
  } catch (e) {
    console.error(`${id}:`, e instanceof Error ? e.message : e);
    await sleep(1000);
  }
}
