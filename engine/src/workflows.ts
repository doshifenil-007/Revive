import { setTimeout as sleep } from "node:timers/promises";

import { pool } from "./db.js";
import {
  PermanentError,
  TransientError,
  type Workflow,
} from "./sdk.js";

const rawDelay = Number(process.env.STEP_DELAY_MS ?? 1000);
const delay =
  Number.isFinite(rawDelay) && rawDelay >= 0 ? rawDelay : 1000;

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

async function effect(key: string, action: string) {
  // Deterministic worker crash trigger for automated E2E tests only.
  if (
    process.env.REVIVE_ENABLE_TEST_FAULTS === "true" &&
    process.env.SAGA_CRASH_ACTION === action &&
    action.startsWith("compensate_")
  ) {
    console.error(`[PASS 7] Simulating worker crash during ${action}`);
    process.exit(1);
  }

  console.log(`[execute] ${key} ${action} started`);

  await sleep(delay);

  await pool.query(
    "INSERT INTO engine.effects VALUES ($1, $2) ON CONFLICT DO NOTHING",
    [key, action]
  );

  console.log(`[execute] ${key} ${action} completed`);

  return {
    action,
    ok: true,
  };
}

// --------------------------------------------------
// DURABLE RETRY DEMO COUNTER
// --------------------------------------------------

/**
 * Atomically increments and returns a persistent retry-demo counter.
 *
 * The counter is stored in engine.effects.action as a numeric string.
 * The idempotency key is unique per workflow activity.
 *
 * Concurrent attempts cannot lose increments because PostgreSQL
 * serializes the conflicting row update.
 */
async function incrementRetryDemoCounter(
  counterKey: string
): Promise<number> {
  const result = await pool.query(
    `INSERT INTO engine.effects (idempotency_key, action)
     VALUES ($1, '1')
     ON CONFLICT (idempotency_key)
     DO UPDATE SET
       action = (engine.effects.action::integer + 1)::text
     RETURNING action`,
    [counterKey]
  );

  const count = Number(result.rows[0]?.action);

  if (!Number.isSafeInteger(count) || count < 1) {
    throw new Error(
      "Invalid durable retry-demo counter value"
    );
  }

  return count;
}

export const workflows: Record<string, Workflow> = {
  async order(ctx, input) {
    const orderInput = isRecord(input) ? input : {};

    console.log("Order workflow started");

    await ctx.run(
      "reserve_stock",
      (k) => effect(k, "reserve_stock")
    );

    await ctx.run("charge_payment", async (k) => {
      if (orderInput.declineCard === true) {
        throw new PermanentError("card declined");
      }

      return effect(k, "charge_payment");
    });

    await ctx.run(
      "notify_restaurant",
      (k) => effect(k, "notify_restaurant")
    );

    await ctx.run(
      "send_receipt",
      (k) => effect(k, "send_receipt")
    );

    console.log("Order workflow completed");

    return {
      done: true,
    };
  },

  async durable_sleep_demo(ctx) {
    await ctx.run(
      "before_sleep",
      (k) => effect(k, "before_sleep")
    );

    await ctx.sleep("wait_10_seconds", 10000);

    await ctx.run(
      "after_sleep",
      (k) => effect(k, "after_sleep")
    );

    return {
      done: true,
      durableSleepTest: true,
    };
  },

  async signal_demo(ctx) {
    await ctx.run(
      "before_approval",
      (k) => effect(k, "before_approval")
    );

    const approval = await ctx.wait_for_signal<{
      approved: boolean;
      message?: string;
    }>("restaurant_approval");

    if (!isRecord(approval) || approval.approved !== true) {
      throw new PermanentError("Restaurant rejected order");
    }

    await ctx.run(
      "after_approval",
      (k) => effect(k, "after_approval")
    );

    return {
      done: true,
      approval,
    };
  },

  async saga_demo(ctx) {
    console.log("Saga demo started");

    await ctx.saga(
      "reserve_inventory",
      (key) => effect(key, "reserve_inventory"),
      async (key) => {
        await effect(key, "compensate_inventory");
      }
    );

    await ctx.saga(
      "authorize_payment",
      (key) => effect(key, "authorize_payment"),
      async (key) => {
        await effect(key, "compensate_payment");
      }
    );

    throw new PermanentError("saga demo failure");
  },

  async saga_crash_demo(ctx) {
    console.log("Saga crash recovery demo started");

    await ctx.saga(
      "reserve_inventory",
      (key) => effect(key, "reserve_inventory"),
      async (key) => {
        await effect(key, "compensate_inventory");
      }
    );

    await ctx.saga(
      "authorize_payment",
      (key) => effect(key, "authorize_payment"),
      async (key) => {
        await effect(key, "compensate_payment");
      }
    );

    throw new PermanentError("saga crash recovery test");
  },

  async retry_demo(ctx, input) {
    const retryInput = isRecord(input) ? input : {};
    const failCount =
      retryInput.failCount === undefined ? 2 : retryInput.failCount;

    if (
      typeof failCount !== "number" ||
      !Number.isInteger(failCount) ||
      failCount < 0 ||
      failCount > 5
    ) {
      throw new PermanentError(
        "retry_demo failCount must be an integer between 0 and 5"
      );
    }

    await ctx.run("retry_activity", async (key) => {
      const counterKey = `${key}:retry-demo-counter`;

      const attemptNumber =
        await incrementRetryDemoCounter(counterKey);

      console.log(
        `[RETRY DEMO] Activity attempt ${attemptNumber}; configured failures=${failCount}`
      );

      // Fail exactly failCount times, then succeed.
      if (attemptNumber <= failCount) {
        throw new TransientError(
          `Temporary service unavailable (demo attempt ${attemptNumber}/${failCount})`
        );
      }

      return effect(key, "retry_activity");
    });

    return {
      done: true,
      retryTest: true,
      configuredFailures: failCount,
    };
  },
};
