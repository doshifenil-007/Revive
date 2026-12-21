import { readFileSync } from "node:fs";
import { pool } from "./db.js";

async function migrate() {
  try {
    await pool.query(
      readFileSync(new URL("./schema.sql", import.meta.url), "utf8")
    );

    console.log("engine schema ready");
  } catch (error) {
    console.error("Migration failed:", error);
    process.exitCode = 1;
  } finally {
    await pool.end();
  }
}

migrate();