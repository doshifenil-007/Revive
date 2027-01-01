import { readFileSync } from "node:fs";
import { pool } from "./db.js";

async function migrate() {
  const client = await pool.connect();
  try {
    const sql = readFileSync(new URL("./schema.sql", import.meta.url), "utf8");
    await client.query("BEGIN");
    await client.query(sql);
    await client.query("COMMIT");

    console.log("engine schema ready");
  } catch (error) {
    await client.query("ROLLBACK").catch(() => {});
    console.error(
      "Migration failed:",
      error instanceof Error ? error.message : "Unknown error"
    );
    process.exitCode = 1;
  } finally {
    client.release();
    await pool.end();
  }
}

migrate();
