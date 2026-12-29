
import {
  append,
  history,
  scheduleSleep,
  waitForSignal,
  type Run,
  type Event,
} from "./store.js";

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

export class TransientError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "TransientError";
  }
}

export class WorkflowSleeping extends Error {
  constructor() {
    super("Workflow is sleeping");
    this.name = "WorkflowSleeping";
  }
}

export class WorkflowWaitingSignal extends Error {
  constructor() {
    super("Workflow is waiting for a signal");
    this.name = "WorkflowWaitingSignal";
  }
}

type SagaStep = {
  name: string;
  compensationKey: string;
  result: unknown;
  compensate: (
    compensationKey: string,
    result: unknown
  ) => Promise<void>;
};

export type WorkflowContext = {
  run<T>(
    name: string,
    activity: (idempotencyKey: string) => Promise<T>
  ): Promise<T>;

  saga<T>(
    name: string,
    action: (idempotencyKey: string) => Promise<T>,
    compensate: (
      compensationKey: string,
      result: T
    ) => Promise<void>
  ): Promise<T>;

  sleep(name: string, durationMs: number): Promise<void>;

  wait_for_signal<T = unknown>(name: string): Promise<T>;
};

export type Workflow = (
  ctx: WorkflowContext,
  input: unknown
) => Promise<unknown>;

// --------------------------------------------------
// SIGNAL VALIDATION
// --------------------------------------------------

function validateSignalName(name: string): void {
  if (
    typeof name !== "string" ||
    name.trim().length === 0 ||
    name.length > 128
  ) {
    throw new PermanentError("Invalid signal name");
  }
}

function validateSignalPayload(payload: unknown): void {
  let serialized: string | undefined;

  try {
    serialized = JSON.stringify(payload);
  } catch {
    throw new PermanentError(
      "Signal payload is not valid JSON data"
    );
  }

  if (serialized === undefined) {
    throw new PermanentError(
      "Signal payload is not valid JSON data"
    );
  }

  if (Buffer.byteLength(serialized, "utf8") > 64 * 1024) {
    throw new PermanentError(
      "Signal payload exceeds the 64 KB limit"
    );
  }
}

// --------------------------------------------------
// WORKFLOW EXECUTION
// --------------------------------------------------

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

  const timers = events.filter(
    (event) => event.type === "TimerScheduled"
  );

  const receivedSignals = events.filter(
    (event) => event.type === "SignalReceived"
  );

  const waitingSignals = events.filter(
    (event) => event.type === "SignalWaiting"
  );

  const completedCompensations = new Set(
    events
      .filter(
        (event) => event.type === "CompensationCompleted"
      )
      .map((event) => event.name)
  );

  const sagaSteps: SagaStep[] = [];

  let activityIndex = 0;
  let timerIndex = 0;

  const ctx: WorkflowContext = {
    async run<T>(
      name: string,
      activity: (idempotencyKey: string) => Promise<T>
    ): Promise<T> {
      const existing = activities[activityIndex++];

      if (existing) {
        if (existing.name !== name) {
          throw new NonDeterminismError(
            `Expected activity "${existing.name}" but got "${name}"`
          );
        }

        return existing.payload.result as T;
      }

      const idempotencyKey = `${run.run_id}:${seq + 1}`;

      const result = await activity(idempotencyKey);

      await append(run, {
        seq: seq + 1,
        type: "ActivityCompleted",
        name,
        payload: {
          result,
          idempotencyKey,
        },
      });

      seq++;

      return result;
    },

    async saga<T>(
      name: string,
      action: (idempotencyKey: string) => Promise<T>,
      compensate: (
        compensationKey: string,
        result: T
      ) => Promise<void>
    ): Promise<T> {
      const result = await ctx.run(name, action);

      const compensationKey =
        `${run.run_id}:compensate:${name}`;

      const existingStep = sagaSteps.find(
        (step) => step.name === name
      );

      if (existingStep) {
        throw new NonDeterminismError(
          `Saga step "${name}" was registered more than once`
        );
      }

      sagaSteps.push({
        name,
        compensationKey,
        result,
        compensate: compensate as (
          compensationKey: string,
          result: unknown
        ) => Promise<void>,
      });

      return result;
    },

    async sleep(
      name: string,
      durationMs: number
    ): Promise<void> {
      if (
        !Number.isFinite(durationMs) ||
        durationMs < 0
      ) {
        throw new PermanentError(
          "Sleep duration must be a valid non-negative number"
        );
      }

      const existing = timers[timerIndex++];

      if (existing) {
        if (
          existing.name !== name ||
          existing.payload.durationMs !== durationMs
        ) {
          throw new NonDeterminismError(
            `Timer "${name}" changed during replay`
          );
        }

        const wakeAt = new Date(
          existing.payload.wakeAt
        );

        if (wakeAt.getTime() > Date.now()) {
          throw new WorkflowSleeping();
        }

        return;
      }

      const wakeAt = new Date(
        Date.now() + durationMs
      );

      await scheduleSleep(
        run,
        wakeAt,
        {
          seq: seq + 1,
          type: "TimerScheduled",
          name,
          payload: {
            durationMs,
            wakeAt: wakeAt.toISOString(),
          },
        }
      );

      seq++;

      throw new WorkflowSleeping();
    },

    async wait_for_signal<T = unknown>(
      name: string
    ): Promise<T> {
      validateSignalName(name);

      // Signals are persisted in history with the raw payload.
      // Do not read received.payload.value or received.payload.payload.
      const received = receivedSignals.find(
        (event) => event.name === name
      );

      if (received) {
        validateSignalPayload(received.payload);

        return received.payload as T;
      }

      const alreadyWaiting = waitingSignals.find(
        (event) => event.name === name
      );

      if (alreadyWaiting) {
        throw new WorkflowWaitingSignal();
      }

      await waitForSignal(run, name, {
        seq: seq + 1,
        type: "SignalWaiting",
        name,
        payload: {},
      });

      seq++;

      throw new WorkflowWaitingSignal();
    },
  };

  try {
    const result = await workflow(ctx, run.input);

    await append(
      run,
      {
        seq: seq + 1,
        type: "WorkflowCompleted",
        name: run.workflow_name,
        payload: {
          result,
        },
      },
      {
        status: "completed",
        result,
      }
    );

    seq++;
  } catch (error) {
    if (
      error instanceof NonDeterminismError ||
      error instanceof WorkflowSleeping ||
      error instanceof WorkflowWaitingSignal
    ) {
      throw error;
    }

    if (error instanceof PermanentError) {
      console.log(
        `[REVIVE] Permanent failure in run ${run.run_id}: ${error.message}`
      );

      // Compensate completed Saga steps in reverse order.
      for (const step of [...sagaSteps].reverse()) {
        if (completedCompensations.has(step.name)) {
          console.log(
            `[REVIVE] Skipping completed compensation: ${step.name}`
          );

          continue;
        }

        await append(run, {
          seq: seq + 1,
          type: "CompensationStarted",
          name: step.name,
          payload: {
            compensationKey: step.compensationKey,
          },
        });

        seq++;

        console.log(
          `[REVIVE] Compensating Saga step: ${step.name}`
        );

        // A failure here leaves the run retryable.
        // CompensationCompleted is written only after success.
        await step.compensate(
          step.compensationKey,
          step.result
        );

        await append(run, {
          seq: seq + 1,
          type: "CompensationCompleted",
          name: step.name,
          payload: {
            compensationKey: step.compensationKey,
          },
        });

        seq++;

        completedCompensations.add(step.name);

        console.log(
          `[REVIVE] Compensation completed: ${step.name}`
        );
      }

      await append(
        run,
        {
          seq: seq + 1,
          type: "WorkflowFailed",
          name: run.workflow_name,
          payload: {
            error: error.message,
            compensated: sagaSteps.map(
              (step) => step.name
            ),
          },
        },
        {
          status: "failed",
          error: error.message,
        }
      );

      seq++;

      return;
    }

    // Unexpected errors remain retryable by the worker.
    throw error;
  }
}
