
import { append, history, type Run, type Event } from "./store.js";

export class NonDeterminismError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "NonDeterminismError";
  }
}

export class PermanentError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "PermanentError";
  }
}

export interface WorkflowContext {
  run<T>(
    name: string,
    activity: (idempotencyKey: string) => Promise<T>
  ): Promise<T>;
}

export type Workflow = (
  ctx: WorkflowContext,
  input: any
) => Promise<unknown>;

export async function execute(
  run: Run,
  workflow: Workflow
): Promise<void> {
  const events = await history(run.run_id);

  let seq = events.reduce(
    (max, event) => Math.max(max, event.seq),
    0
  );

  const activities = events.filter(
    (event) => event.type === "ActivityCompleted"
  );

  let activityIndex = 0;

  const ctx: WorkflowContext = {
    async run<T>(
      name: string,
      activity: (idempotencyKey: string) => Promise<T>
    ): Promise<T> {
      const recorded = activities[activityIndex];

      // A previously completed activity must replay from history.
      if (recorded) {
        if (recorded.name !== name) {
          throw new NonDeterminismError(
            `history has ${recorded.name}, code has ${name}`
          );
        }

        activityIndex++;

        console.log(
          `[replay ] ${run.run_id} step ${activityIndex} ${name}`
        );

        return recorded.payload.result as T;
      }

      // No saved result: execute this activity for real.
      const currentIndex = activityIndex + 1;
      const key = `${run.run_id}:${seq + 1}`;

      console.log(
        `[execute] ${run.run_id} step ${currentIndex} ${name}`
      );

      const result = await activity(key);

      const event: Event = {
        seq: ++seq,
        type: "ActivityCompleted",
        name,
        payload: { result }
      };

      await append(run, event);

      activityIndex++;

      return result;
    }
  };

  try {
    const result = await workflow(ctx, run.input);

    await append(
      run,
      {
        seq: ++seq,
        type: "WorkflowCompleted",
        name: null,
        payload: { result }
      },
      {
        status: "completed",
        result
      }
    );

    console.log(`[completed] ${run.run_id}`);
  } catch (error) {
    if (error instanceof NonDeterminismError) {
      throw error;
    }

    if (error instanceof PermanentError) {
      await append(
        run,
        {
          seq: ++seq,
          type: "WorkflowFailed",
          name: null,
          payload: { error: error.message }
        },
        {
          status: "failed",
          error: error.message
        }
      );

      console.error(`[failed] ${run.run_id}: ${error.message}`);
      return;
    }

    // Temporary errors are passed back to the worker.
    // The worker/store should decide retry or dead state.
    throw error;
  }
}
