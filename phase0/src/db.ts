import pg from "pg";

export const DATABASE_URL =
  process.env.DATABASE_URL ?? "postgresql://postgres:pw@localhost:5432/postgres";

export async function connect(): Promise<pg.Client> {
  const client = new pg.Client({ connectionString: DATABASE_URL });
  await client.connect();
  return client;
}

