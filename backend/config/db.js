const fs = require("fs");
const { Pool } = require("pg");

const requiredEnvironmentVariables = ["DB_NAME", "DB_USER"];

const missingEnvironmentVariables = requiredEnvironmentVariables.filter(
  (name) => !process.env[name]
);

if (missingEnvironmentVariables.length > 0) {
  throw new Error(
    `Missing required database environment variables: ${missingEnvironmentVariables.join(", ")}`
  );
}

const passwordFile = process.env.DB_PASSWORD_FILE || "/run/secrets/db_password";
let password;
try {
  password = fs.readFileSync(passwordFile, "utf8").trim();
} catch (error) {
  throw new Error(
    `Unable to read database password secret at ${passwordFile}: ${error.message}`
  );
}

if (!password) {
  throw new Error(`Database password secret at ${passwordFile} is empty`);
}

const pool = new Pool({
  host: process.env.DB_HOST || "localhost",
  port: Number(process.env.DB_PORT || 5432),
  user: process.env.DB_USER,
  password,
  database: process.env.DB_NAME,
});

const connectDB = async () => {
  await pool.query("SELECT 1");
  console.log(`PostgreSQL connected: ${process.env.DB_HOST || "localhost"}`);
};

module.exports = {
  pool,
  connectDB,
};
