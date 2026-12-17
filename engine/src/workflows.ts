import { setTimeout as sleep } from "node:timers/promises";
import { pool } from "./db.js";
import { PermanentError, type Workflow } from "./sdk.js";

const delay = Number(process.env.STEP_DELAY_MS ?? 1000);

async function effect(key: string, action: string) {
  await sleep(delay); // pretend to be slow, so you can kill the worker here
  await pool.query("INSERT INTO engine.effects VALUES ($1, $2) ON CONFLICT DO NOTHING", [key, action]);
  return { action, ok: true };
}

export const workflows: Record<string, Workflow> = {
  async order(ctx, input) {
    await ctx.run("reserve_stock", (k) => effect(k, "reserve_stock"));
    await ctx.run("charge_payment", async (k) => {
      if (input?.declineCard) throw new PermanentError("card declined");
      return effect(k, "charge_payment");
    });
    await ctx.run("notify_restaurant", (k) => effect(k, "notify_restaurant"));
    await ctx.run("send_receipt", (k) => effect(k, "send_receipt"));
    return { done: true };
  },
};

