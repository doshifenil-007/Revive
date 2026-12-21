console.log("LOADING DB FILE:", import.meta.url);
import pg from "pg";

export const pool = new pg.Pool({
  host: "127.0.0.1",
  port: 5432,
  database: "revive",
  user: "postgres",
  password: "Shivali@123$",
});

pool.on("error", (e) => console.error("db pool:", e.message));

console.log("DB CONFIG:", {
  host: "127.0.0.1",
  port: 5432,
  database: "revive",
  user: "postgres",
});