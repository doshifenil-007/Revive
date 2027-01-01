import { setTimeout as sleep } from "node:timers/promises";

import {
  execute,
  NonDeterminismError,
  PermanentError,
  WorkflowSleeping,
  WorkflowWaitingSignal,
} from "./sdk.js";

import {
  claim,
  heartbeat,
  pause,
  retry,
  LeaseLostError,
} from "./store.js";

import { workflows } from "./workflows.js";

const id = `worker-${process.pid}`;

const leaseMs = Number(process.env.LEASE_MS ?? 30000);

if (!Number.isFinite(leaseMs) || leaseMs < 3000) {
  throw new Error("LEASE_MS must be a valid number >= 3000");
}

const pollMs = 500;

console.log(`${id} started`);

for (;;) {
  try {
    const run = await claim(
      id,
      Object.keys(workflows),
      leaseMs
    );

    if (!run) {
      await sleep(pollMs);
      continue;
    }

    console.log(`${id}: claimed run ${run.run_id}`);

    let leaseLost = false;
    let heartbeatInProgress = false;

    const heartbeatInterval = Math.max(
      1000,
      Math.floor(leaseMs / 3)
    );

    const beat = setInterval(async () => {
      if (heartbeatInProgress || leaseLost) {
        return;
      }

      heartbeatInProgress = true;

      try {
        await heartbeat(run, leaseMs);
      } catch (error) {
        leaseLost = true;

        console.error(
          `${id}: heartbeat failed for ${run.run_id}:`,
          error instanceof Error ? error.message : error
        );
      } finally {
        heartbeatInProgress = false;
      }
    }, heartbeatInterval);

    try {
      await execute(
        run,
        workflows[run.workflow_name]
      );

      if (leaseLost) {
        console.error(
          `${id}: execution returned for ${run.run_id}, ` +
          "but lease was lost; no further run updates will be attempted"
        );
      } else {
        console.log(
          `${id}: run ${run.run_id} executed`
        );
      }
    } catch (error) {
      if (
        error instanceof WorkflowSleeping ||
        error instanceof WorkflowWaitingSignal
      ) {
        console.log(
          `${id}: ${run.run_id} suspended durably; ` +
          "waiting for timer or signal"
        );
      } else if (error instanceof NonDeterminismError) {
        if (leaseLost) {
          console.error(
            `${id}: cannot pause ${run.run_id}; lease lost`
          );
        } else {
          try {
            await pause(run, error.message);

            console.error(
              `${id}: ${error.message}; run paused due to non-determinism`
            );
          } catch (pauseError) {
            console.error(
              `${id}: failed to pause ${run.run_id}:`,
              pauseError instanceof Error
                ? pauseError.message
                : pauseError
            );
          }
        }
      } else if (
        error instanceof LeaseLostError ||
        leaseLost
      ) {
        console.error(
          `${id}: abandoned run ${run.run_id}; lease lost`
        );
      } else if (error instanceof PermanentError) {
        // Escaped PermanentError (e.g. from a compensation handler): pause for inspection
        // rather than leaving the run stuck leased until timeout.
        try {
          await pause(run, error.message);

          console.error(
            `${id}: permanent failure in ${run.run_id}: ${error.message}; run paused`
          );
        } catch (pauseError) {
          console.error(
            `${id}: failed to pause ${run.run_id} after permanent failure:`,
            pauseError instanceof Error
              ? pauseError.message
              : pauseError
          );
        }
      } else {
        const message =
          error instanceof Error
            ? error.message
            : String(error);

        try {
          await retry(run, message);

          console.error(
            `${id}: run ${run.run_id} queued for retry: ${message}`
          );
        } catch (retryError) {
          if (retryError instanceof LeaseLostError) {
            console.error(
              `${id}: cannot retry ${run.run_id}; lease lost`
            );
          } else {
            console.error(
              `${id}: retry failed for ${run.run_id}:`,
              retryError instanceof Error
                ? retryError.message
                : retryError
            );
          }
        }
      }
    } finally {
      clearInterval(beat);
    }
  } catch (error) {
    console.error(
      `${id}:`,
      error instanceof Error ? error.message : error
    );

    await sleep(1000);
  }
}
