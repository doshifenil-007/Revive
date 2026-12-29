
import "dotenv/config";
import pg from "pg";
const requiredEnv = [
  "DB_HOST",
  "DB_PORT",
  "DB_NAME",
  "DB_USER",
  "DB_PASSWORD",
] as const;

for (const key of requiredEnv) {
  if (!process.env[key]?.trim()) {
    throw new Error(`Missing required environment variable: ${key}`);
  }
}

const pool = new pg.Pool({
  host: process.env.DB_HOST || "127.0.0.1",
  port: Number(process.env.DB_PORT || 5432),
  database: process.env.DB_NAME!,
  user: process.env.DB_USER!,
  password: process.env.DB_PASSWORD!,
  connectionTimeoutMillis: 5000,
});

async function check() {
  try {
    const result = await pool.query(`
      SELECT datname
      FROM pg_database
      ORDER BY datname;
    `);

    console.log("PostgreSQL connection successful.");
    console.log("Available databases:");

    for (const row of result.rows) {
      console.log(row.datname);
    }
  } catch (error) {
    console.error(
      "Database check failed:",
      error instanceof Error ? error.message : "Unknown error"
    );

    process.exitCode = 1;
  } finally {
    await pool.end();
  }
}

check();
