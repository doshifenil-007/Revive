import express, {
  type Request,
  type Response,
  type NextFunction,
} from "express";

import { pool } from "./db.js";
import { workflows } from "./workflows.js";

import {
  createRun,
  history,
  deliverSignal,
  InvalidInputError,
  SignalValidationError,
  SignalPayloadTooLargeError,
  SignalNotFoundError,
  SignalConflictError,
} from "./store.js";

const app = express();

app.disable("x-powered-by");

app.use((_req, res, next) => {
  res.setHeader("X-Content-Type-Options", "nosniff");
  res.setHeader("X-Frame-Options", "DENY");
  res.setHeader("Cache-Control", "no-store");
  res.setHeader("Referrer-Policy", "no-referrer");
  next();
});

app.use(
  express.json({
    limit: "100kb",
    strict: true,
  })
);

const UUID =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

const MAX_NAME_LENGTH = 128;
const MAX_IDEMPOTENCY_KEY_LENGTH = 255;
const MAX_SIGNAL_NAME_LENGTH = 128;

function isJsonObject(
  value: unknown
): value is Record<string, unknown> {
  return (
    typeof value === "object" &&
    value !== null &&
    !Array.isArray(value)
  );
}

function safeError(
  error: unknown,
  res: Response
) {
  const message =
    error instanceof Error
      ? error.message
      : "Unknown internal error";

  // Keep detailed errors server-side only.
  console.error("[API] Internal request error:", message);

  if (!res.headersSent) {
    res.status(500).json({
      error: "Internal server error",
    });
  }
}

// --------------------------------------------------
// CREATE RUN
// --------------------------------------------------

app.post(
  "/v1/runs",
  async (req, res) => {
    const body = req.body;

    if (!isJsonObject(body)) {
      res.status(400).json({
        error: "Request body must be a JSON object",
      });
      return;
    }

    const name = body.name;

    const input =
      body.input === undefined
        ? {}
        : body.input;

    const idempotencyKey =
      body.idempotencyKey === undefined ||
      body.idempotencyKey === null
        ? null
        : body.idempotencyKey;

    if (
      typeof name !== "string" ||
      !name.trim() ||
      name.length > MAX_NAME_LENGTH
    ) {
      res.status(400).json({
        error: "name must be a non-empty string up to 128 characters",
      });
      return;
    }

    const trimmedName = name.trim();

    if (!Object.hasOwn(workflows, trimmedName)) {
      res.status(400).json({
        error: "Unknown workflow name",
      });
      return;
    }

    if (!isJsonObject(input)) {
      res.status(400).json({
        error: "input must be a JSON object",
      });
      return;
    }

    if (
      idempotencyKey !== null &&
      (
        typeof idempotencyKey !== "string" ||
        !idempotencyKey.trim() ||
        idempotencyKey.length > MAX_IDEMPOTENCY_KEY_LENGTH
      )
    ) {
      res.status(400).json({
        error: "idempotencyKey must be a non-empty string up to 255 characters",
      });
      return;
    }

    const trimmedKey =
      idempotencyKey === null ? null : idempotencyKey.trim();

    try {
      const { run, created } = await createRun(
        trimmedName,
        input,
        trimmedKey
      );

      res
        .status(created ? 201 : 200)
        .json(run);
    } catch (error) {
      if (error instanceof InvalidInputError) {
        res.status(400).json({ error: error.message });
        return;
      }
      safeError(error, res);
    }
  }
);

// --------------------------------------------------
// LIST RUNS
// --------------------------------------------------

app.get(
  "/v1/runs",
  async (_req, res) => {
    try {
      const { rows } = await pool.query(
        `SELECT *
         FROM engine.runs
         ORDER BY created_at DESC
         LIMIT 50`
      );

      res.json(rows);
    } catch (error) {
      safeError(error, res);
    }
  }
);

// --------------------------------------------------
// FIND RUN
// --------------------------------------------------

async function findRun(id: string) {
  if (!UUID.test(id)) {
    return undefined;
  }

  const result = await pool.query(
    `SELECT *
     FROM engine.runs
     WHERE run_id = $1`,
    [id]
  );

  return result.rows[0];
}

// --------------------------------------------------
// GET RUN
// --------------------------------------------------

app.get(
  "/v1/runs/:id",
  async (req, res) => {
    try {
      const run = await findRun(req.params.id);

      if (!run) {
        res.status(404).json({
          error: "not found",
        });
        return;
      }

      res.json(run);
    } catch (error) {
      safeError(error, res);
    }
  }
);

// --------------------------------------------------
// GET RUN HISTORY
// --------------------------------------------------

app.get(
  "/v1/runs/:id/history",
  async (req, res) => {
    try {
      const id = req.params.id;

      if (!UUID.test(id)) {
        res.status(400).json({
          error: "Invalid run ID",
        });
        return;
      }

      const run = await findRun(id);

      if (!run) {
        res.status(404).json({
          error: "not found",
        });
        return;
      }

      res.json(await history(id));
    } catch (error) {
      safeError(error, res);
    }
  }
);

// --------------------------------------------------
// DELIVER SIGNAL
// --------------------------------------------------

app.post(
  "/v1/runs/:id/signal",
  async (req, res) => {
    const id = req.params.id;
    const body = req.body;

    if (!UUID.test(id)) {
      res.status(400).json({
        error: "Invalid run ID",
      });
      return;
    }

    if (!isJsonObject(body)) {
      res.status(400).json({
        error: "Request body must be a JSON object",
      });
      return;
    }

    const name = body.name;

    const payload =
      body.payload === undefined
        ? null
        : body.payload;

    if (
      typeof name !== "string" ||
      !name.trim() ||
      name.length > MAX_SIGNAL_NAME_LENGTH
    ) {
      res.status(400).json({
        error: "Signal name must be a non-empty string up to 128 characters",
      });
      return;
    }

    const trimmedName = name.trim();

    try {
      await deliverSignal(
        id,
        trimmedName,
        payload
      );

      res.json({
        run_id: id,
        signal: trimmedName,
        delivered: true,
      });
    } catch (error) {
      if (error instanceof SignalValidationError) {
        res.status(400).json({ error: error.message });
        return;
      }

      if (error instanceof SignalPayloadTooLargeError) {
        res.status(413).json({ error: error.message });
        return;
      }

      if (error instanceof SignalNotFoundError) {
        res.status(404).json({ error: error.message });
        return;
      }

      if (error instanceof SignalConflictError) {
        res.status(409).json({ error: error.message });
        return;
      }

      safeError(error, res);
    }
  }
);

// --------------------------------------------------
// INVALID JSON HANDLING
// --------------------------------------------------

app.use(
  (
    error: any,
    _req: Request,
    res: Response,
    _next: NextFunction
  ) => {
    if (error instanceof SyntaxError && "body" in error) {
      res.status(400).json({
        error: "Malformed JSON request body",
      });
      return;
    }

    if (error?.type === "entity.too.large") {
      res.status(413).json({
        error: "Request body exceeds 100KB limit",
      });
      return;
    }

    safeError(error, res);
  }
);

// --------------------------------------------------
// START SERVER
// --------------------------------------------------

const port = Number(process.env.PORT ?? 3000);

if (
  !Number.isInteger(port) ||
  port < 1 ||
  port > 65535
) {
  throw new Error("PORT must be a valid TCP port");
}

const server = app.listen(port, "127.0.0.1", () => {
  console.log(`server on http://localhost:${port}`);
});

server.on("error", (error) => {
  console.error("Server failed to start:", error.message);
  process.exit(1);
});

for (const sig of ["SIGINT", "SIGTERM"] as const) {
  process.on(sig, () => {
    server.close(() => {
      void pool.end().finally(() => process.exit(0));
    });
  });
}
