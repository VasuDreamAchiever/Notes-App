require("dotenv").config({
  path: require("path").join(__dirname, "..", ".env"),
});

const fs = require("fs");
const path = require("path");
const { pool } = require("../config/db");

const initializeDatabase = async () => {
  const client = await pool.connect();
  let migrationLockAcquired = false;
  try {
    await client.query("SELECT pg_advisory_lock($1, $2)", [53117, 4]);
    migrationLockAcquired = true;

    const schema = fs.readFileSync(
      path.join(__dirname, "..", "db", "schema.sql"),
      "utf8",
    );
    await client.query(schema);

    const migrationsDirectory = path.join(__dirname, "..", "migrations");
    const migrations = fs
      .readdirSync(migrationsDirectory)
      .filter((file) => file.endsWith(".sql"))
      .sort();

    for (const migration of migrations) {
      const migrationSql = fs.readFileSync(
        path.join(migrationsDirectory, migration),
        "utf8",
      );
      await client.query(migrationSql);
      console.log(`Applied database migration: ${migration}`);
    }

    console.log("PostgreSQL application schema is ready.");
  } finally {
    if (migrationLockAcquired) {
      try {
        await client.query("SELECT pg_advisory_unlock($1, $2)", [53117, 4]);
      } catch (error) {
        console.error("Could not release database migration lock:", error);
      }
    }
    client.release();
  }
};

initializeDatabase()
  .catch((error) => {
    console.error(`Error initializing database: ${error.message}`);
    process.exitCode = 1;
  })
  .finally(() => pool.end());
