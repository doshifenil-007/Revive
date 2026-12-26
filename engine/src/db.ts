import "dotenv/config";
import pg from "pg";

console.log("LOADING DB FILE:", import.meta.url);

export const pool = new pg.Pool({
  host: process.env.DB_HOST || "127.0.0.1",
  port: Number(process.env.DB_PORT || 5432),
  database: process.env.DB_NAME || "revive",
  user: process.env.DB_USER || "postgres",
  password: process.env.DB_PASSWORD,
});

pool.on("error", (e) => console.error("db pool:", e.message));

console.log("DB CONFIG:", {
  host: process.env.DB_HOST || "127.0.0.1",
  port: Number(process.env.DB_PORT || 5432),
  database: process.env.DB_NAME || "revive",
  user: process.env.DB_USER || "postgres",
});