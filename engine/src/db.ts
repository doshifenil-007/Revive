import pg from "pg";

export const pool = new pg.Pool({
  connectionString: process.env.DATABASE_URL ?? "postgresql://postgres:pw@localhost:5432/postgres",
});
pool.on("error", (e) => console.error("db pool:", e.message));

