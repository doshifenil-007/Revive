import pg from "pg";

const pool = new pg.Pool({
  host: "127.0.0.1",
  port: 5432,
  database: "postgres",
  user: "postgres",
  password: "Shivali@123$",
});

async function check() {
  try {
    const result = await pool.query(`
      SELECT datname, length(datname) AS name_length
      FROM pg_database
      ORDER BY datname;
    `);

    for (const row of result.rows) {
      console.log(
        "Database name:", JSON.stringify(row.datname),
        "Length:", row.name_length
      );
    }
  } catch (error) {
    console.error(error);
  } finally {
    await pool.end();
  }
}

check();