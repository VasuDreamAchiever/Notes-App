require("dotenv").config({
  path: require("path").join(__dirname, "..", ".env"),
});

const { pool, connectDB } = require("../config/db");
const {
  assertOnboardingAdmission,
  createOnboardingRequest,
  lockOnboardingAdmission,
} = require("../services/employeeOnboarding");
const { enqueueEmployeeOutboxEvent } = require("../services/employeeOutbox");

function parsePositiveInteger(value, name, fallback) {
  const parsed = value === undefined ? fallback : Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < 1) {
    throw new Error(`${name} must be a positive integer`);
  }
  return parsed;
}

function buildEmployees(count, runId) {
  return Array.from({ length: count }, (_, index) => ({
    name: `Onboarding Test Employee ${index + 1}`,
    email: `onboarding-${runId}-${index + 1}@example.test`,
    department: "Practice",
    jobTitle: "Onboarding Test",
  }));
}

async function importEmployees(count, runId, chunkSize) {
  await connectDB();
  const employees = buildEmployees(count, runId);
  let insertedCount = 0;
  let skippedCount = 0;

  for (let offset = 0; offset < employees.length; offset += chunkSize) {
    const chunk = employees.slice(offset, offset + chunkSize);
    const client = await pool.connect();
    let transactionStarted = false;
    try {
      await client.query("BEGIN");
      transactionStarted = true;
      await lockOnboardingAdmission(client);
      const emails = chunk.map((employee) => employee.email.toLowerCase());
      const { rows: existingEmployees } = await client.query(
        `SELECT LOWER(email) AS email
         FROM employees
         WHERE LOWER(email) = ANY($1::text[])`,
        [emails],
      );
      const existingEmails = new Set(
        existingEmployees.map((employee) => employee.email),
      );
      const newCount = emails.filter((email) => !existingEmails.has(email)).length;
      if (newCount > 0) {
        await assertOnboardingAdmission(client, newCount, {
          lockAlreadyAcquired: true,
        });
      }
      for (const employeeInput of chunk) {
        const { rows } = await client.query(
          `INSERT INTO employees (name, email, department, job_title)
           VALUES ($1, $2, $3, $4)
           ON CONFLICT DO NOTHING
           RETURNING id, name, email, department, version`,
          [
            employeeInput.name,
            employeeInput.email,
            employeeInput.department,
            employeeInput.jobTitle,
          ],
        );
        if (rows.length === 0) {
          skippedCount += 1;
          continue;
        }

        const employee = rows[0];
        await enqueueEmployeeOutboxEvent(client, "EMPLOYEE_CREATED", employee);
        await createOnboardingRequest(client, employee, "bulk");
        insertedCount += 1;
      }
      await client.query("COMMIT");
      transactionStarted = false;
      console.log(
        `[Onboarding import] Committed chunk offset=${offset} size=${chunk.length} inserted=${insertedCount} skipped=${skippedCount}.`,
      );
    } catch (error) {
      if (transactionStarted) {
        try {
          await client.query("ROLLBACK");
        } catch (rollbackError) {
          console.error("[Onboarding import] Rollback failed:", rollbackError);
        }
      }
      throw error;
    } finally {
      client.release();
    }
  }

  console.log(
    `[Onboarding import] Complete runId=${runId} requested=${count} inserted=${insertedCount} skipped=${skippedCount}.`,
  );
}

const count = parsePositiveInteger(process.argv[2], "count", 1000);
const runId = process.argv[3] || String(Date.now());
const chunkSize = parsePositiveInteger(
  process.env.ONBOARDING_IMPORT_CHUNK_SIZE,
  "ONBOARDING_IMPORT_CHUNK_SIZE",
  50,
);
if (!/^[a-zA-Z0-9-]{1,60}$/.test(runId)) {
  throw new Error("runId may contain only letters, numbers, and hyphens");
}

importEmployees(count, runId, chunkSize)
  .catch((error) => {
    console.error("[Onboarding import] Failed:", error);
    process.exitCode = 1;
  })
  .finally(async () => {
    try {
      await pool.end();
    } catch (error) {
      console.error("[Onboarding import] PostgreSQL shutdown failed:", error);
      process.exitCode = 1;
    }
  });
