// Wipe and re-seed Phase 0 tables. Usage: npm run reset
import { readFileSync } from "node:fs";
import { connect } from "./db.js";

const client = await connect();
await client.query(readFileSync("db/init.sql", "utf8"));
await client.query("TRUNCATE runs RESTART IDENTITY");
await client.query("TRUNCATE steps, side_effects RESTART IDENTITY");
await client.query("INSERT INTO runs (name) VALUES ('a'),('b'),('c'),('d'),('e')");
console.log("DB reset: 5 queued runs (a-e), steps and side_effects empty.");
await client.end();

