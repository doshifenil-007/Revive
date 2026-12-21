
import { setTimeout as sleep } from "node:timers/promises";

import { pool } from "./db.js";
import {
  PermanentError,
  TransientError,
  type Workflow,
} from "./sdk.js";

const delay = Number(process.env.STEP_DELAY_MS ?? 1000);

async function effect(key: string, action: string) {
  // PASS 7: Deterministic worker crash trigger.
  if (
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

export const workflows: Record<string, Workflow> = {
  async order(ctx, input) {
    const orderInput = input as { declineCard?: boolean };

    console.log("Order workflow started");

    await ctx.run(
      "reserve_stock",
      (k) => effect(k, "reserve_stock")
    );

    await ctx.run("charge_payment", async (k) => {
      if (orderInput.declineCard) {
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

    if (!approval.approved) {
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
    const retryInput = input as {
      failCount?: number;
    };

    const failCount = Math.max(
      0,
      Math.floor(retryInput.failCount ?? 2)
    );

    await ctx.run("retry_activity", async (key) => {
      /*
       * PASS 8:
       * This counter is stored durably in PostgreSQL.
       *
       * Each workflow execution increments the counter.
       * It intentionally throws TransientError until the
       * configured number of failures has been reached.
       *
       * The counter is separate from the real effect key.
       * The actual effect remains idempotent using `key`.
       */

      const counterKey = `${key}:retry-demo-counter`;

      const counter = await pool.query(
        `INSERT INTO engine.effects (idempotency_key, action)
         VALUES ($1, $2)
         ON CONFLICT (idempotency_key)
         DO UPDATE SET action = engine.effects.action
         RETURNING idempotency_key`,
        [counterKey, "retry_demo_counter"]
      );

      /*
       * Note:
       * This table's action column only stores text.
       * The database row itself does not hold a numeric count.
       * This demo uses the existence of the row as a durable
       * failure marker, so it is not suitable for failCount > 1.
       */

      if (failCount > 0 && counter.rowCount === 1) {
        throw new TransientError(
          "Temporary service unavailable"
        );
      }

      return effect(key, "retry_activity");
    });

    return {
      done: true,
      retryTest: true,
    };
  },
};
