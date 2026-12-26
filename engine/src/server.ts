
import express from "express";
import { pool } from "./db.js";
import {
  createRun,
  history,
  deliverSignal,
} from "./store.js";

const app = express();
app.use(express.json({ limit: "100kb" }));

const UUID =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

app.post("/v1/runs", async (req, res) => {
  const {
    name,
    input = {},
    idempotencyKey = null,
  } = req.body ?? {};

  if (
    typeof name !== "string" ||
    !name ||
    (
      idempotencyKey !== null &&
      typeof idempotencyKey !== "string"
    )
  ) {
    res.status(400).json({
      error: "name (string) is required; idempotencyKey must be a string",
    });
    return;
  }

  const { run, created } = await createRun(
    name,
    input,
    idempotencyKey
  );

  res.status(created ? 201 : 200).json(run);
});

app.get("/v1/runs", async (_req, res) => {
  const { rows } = await pool.query(
    "SELECT * FROM engine.runs ORDER BY created_at DESC LIMIT 50"
  );

  res.json(rows);
});

async function findRun(id: string) {
  if (!UUID.test(id)) return undefined;

  return (
    await pool.query(
      "SELECT * FROM engine.runs WHERE run_id = $1",
      [id]
    )
  ).rows[0];
}

app.get("/v1/runs/:id", async (req, res) => {
  const run = await findRun(req.params.id);

  if (run) {
    res.json(run);
  } else {
    res.status(404).json({ error: "not found" });
  }
});

app.get("/v1/runs/:id/history", async (req, res) => {
  if (await findRun(req.params.id)) {
    res.json(await history(req.params.id));
  } else {
    res.status(404).json({ error: "not found" });
  }
});

// Deliver a durable signal to a workflow waiting for it.
app.post("/v1/runs/:id/signal", async (req, res) => {
  const id = req.params.id;
  const { name, payload = null } = req.body ?? {};

  if (!UUID.test(id)) {
    res.status(400).json({ error: "Invalid run ID" });
    return;
  }

  if (typeof name !== "string" || !name.trim()) {
    res.status(400).json({
      error: "Signal name is required",
    });
    return;
  }

  try {
    await deliverSignal(id, name, payload);

    res.json({
      run_id: id,
      signal: name,
      delivered: true,
    });
  } catch (e) {
    const message =
      e instanceof Error ? e.message : String(e);

    res.status(
      message === "Run not found" ? 404 : 409
    ).json({ error: message });
  }
});

const port = Number(process.env.PORT ?? 3000);

app.listen(port, "127.0.0.1", (err?: Error) => {
  if (err) throw err;

  console.log(`server on http://localhost:${port}`);
});
