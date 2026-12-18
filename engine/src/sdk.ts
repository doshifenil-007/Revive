import { setTimeout as sleep } from "node:timers/promises";
import { append, history, LeaseLostError, type Event, type Run } from "./store.js";

export class PermanentError extends Error {}
export class NonDeterminismError extends Error {}

export interface Options { retries?: number; baseDelayMs?: number; }
export interface Ctx {
  run<T>(name: string, fn: (idempotencyKey: string) => Promise<T>, opts?: Options): Promise<T>;
}
export type Workflow = (ctx: Ctx, input: any) => Promise<unknown>;

export async function execute(run: Run, workflow: Workflow) {
  const past = new Map<number, Event>((await history(run.run_id)).map((e) => [e.seq, e]));
  if (!past.has(0)) await append(run, { seq: 0, type: "WorkflowStarted", name: run.workflow_name, payload: run.input });
  let seq = 0;
  let fatal: unknown; // engine errors must win even if workflow code catches them

  const ctx: Ctx = {
    async run<T>(name: string, fn: (key: string) => Promise<T>, opts: Options = {}): Promise<T> {
      const mine = ++seq;
      const old = past.get(mine);
      if (old) {
        if (old.name !== name || !old.type.startsWith("Activity")) {
          throw (fatal = new NonDeterminismError(`step ${mine}: history has ${old.name}, code asked ${name}`));
        }
        console.log(`[replay ] ${run.run_id} step ${mine} ${name}`);
        if (old.type === "ActivityFailed") throw new PermanentError(old.payload);
        return old.payload as T;
      }
      const { retries = 3, baseDelayMs = 200 } = opts;
      for (let attempt = 0; ; attempt++) {
        console.log(`[execute] ${run.run_id} step ${mine} ${name}`);
        let value: T;
        try {
          value = await fn(`${run.run_id}:${mine}`);
        } catch (e) {
          if (!(e instanceof PermanentError) && attempt < retries) {
            await sleep(baseDelayMs * 2 ** attempt * (0.5 + Math.random() / 2)); // backoff + jitter
            continue;
          }
          const message = e instanceof Error ? e.message : String(e);
          await append(run, { seq: mine, type: "ActivityFailed", name, payload: message })
            .catch((x) => { throw (fatal = x); });
          throw new PermanentError(message);
        }
        // same JSON shape on first run and on replay
        const saved = JSON.parse(JSON.stringify(value ?? null)) as T;
        await append(run, { seq: mine, type: "ActivityCompleted", name, payload: saved })
          .catch((x) => { throw (fatal = x); });
        return saved;
      }
    },
  };

  try {
    const result = await workflow(ctx, run.input);
    if (fatal) throw fatal;
    await append(run, { seq: seq + 1, type: "WorkflowCompleted", name: null, payload: result },
      { status: "completed", result });
  } catch (caught) {
    const e = fatal ?? caught;
    if (e instanceof LeaseLostError || e instanceof NonDeterminismError) throw e;
    // database/network errors: leave the run leased, it is retried when the lease expires
    if (!(e instanceof PermanentError)) throw e;
    await append(run, { seq: seq + 1, type: "WorkflowFailed", name: null, payload: e.message },
      { status: "failed", error: e.message });
  }
}

