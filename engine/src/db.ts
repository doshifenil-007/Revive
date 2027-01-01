import "dotenv/config";
import pg from "pg";

const required = [
  "DB_HOST",
  "DB_PORT",
  "DB_NAME",
  "DB_USER",
  "DB_PASSWORD",
] as const;

for (const key of required) {
  if (!process.env[key]?.trim()) {
    throw new Error(
      `Missing required database configuration: ${key}`
    );
  }
}

const dbPort = Number(process.env.DB_PORT);

if (
  !Number.isInteger(dbPort) ||
  dbPort < 1 ||
  dbPort > 65535
) {
  throw new Error(
    "Invalid database configuration: DB_PORT must be an integer between 1 and 65535"
  );
}

export const pool = new pg.Pool({
  host: process.env.DB_HOST!,
  port: dbPort,
  database: process.env.DB_NAME!,
  user: process.env.DB_USER!,
  password: process.env.DB_PASSWORD!,
  connectionTimeoutMillis: 10000,
});

pool.on("error", (error) => {
  console.error(
    "Unexpected database pool error:",
    error.message
  );
});
