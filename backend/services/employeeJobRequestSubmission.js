const { createHash } = require("node:crypto");
const { pool } = require("../config/db");

function hash(value) {
  return createHash("sha256").update(value).digest("hex");
}

function normalizeJobs(jobs) {
  return jobs.map(({ employee, employeeId, type }) => ({
    employeeId: Number(employeeId ?? employee.id),
    type,
    name: employee.name,
    email: employee.email,
  }));
}

async function submitEmployeeJobRequest(jobs, idempotencyKey) {
  const normalizedJobs = normalizeJobs(jobs);
  const requestHash = hash(
    JSON.stringify(
      normalizedJobs.map(({ employeeId, type }) => ({ employeeId, type })),
    ),
  );
  if (idempotencyKey !== undefined && idempotencyKey !== null) {
    if (
      typeof idempotencyKey !== "string" ||
      idempotencyKey.trim().length === 0 ||
      idempotencyKey.length > 200
    ) {
      const error = new Error(
        "Idempotency-Key must be a non-empty string of at most 200 characters",
      );
      error.statusCode = 400;
      throw error;
    }
  }
  const idempotencyKeyHash = idempotencyKey ? hash(idempotencyKey) : null;
  const client = await pool.connect();
  let transactionStarted = false;

  try {
    await client.query("BEGIN");
    transactionStarted = true;

    if (idempotencyKeyHash) {
      const { rows } = await client.query(
        `SELECT id, payload
         FROM outbox_events
         WHERE idempotency_key_hash = $1`,
        [idempotencyKeyHash],
      );
      if (rows.length > 0) {
        const existing = rows[0];
        if (existing.payload.requestHash !== requestHash) {
          const error = new Error(
            "Idempotency-Key was already used with a different job request",
          );
          error.statusCode = 409;
          throw error;
        }
        await client.query("COMMIT");
        transactionStarted = false;
        return {
          eventId: String(existing.id),
          jobs: existing.payload.jobs,
          duplicateRequest: true,
        };
      }
    }

    const payload = {
      requestHash,
      jobs: normalizedJobs,
    };
    const { rows: inserted } = await client.query(
      `INSERT INTO outbox_events (
         event_type,
         aggregate_type,
         aggregate_id,
         payload,
         idempotency_key_hash
       )
       VALUES (
         'EMPLOYEE_JOB_SUBMITTED',
         'employee_job_request',
         $1,
         $2::jsonb,
         $3
       )
       ON CONFLICT (idempotency_key_hash)
         WHERE idempotency_key_hash IS NOT NULL
       DO NOTHING
       RETURNING id`,
      [
        normalizedJobs[0].employeeId,
        JSON.stringify(payload),
        idempotencyKeyHash,
      ],
    );

    if (inserted.length === 0) {
      const { rows } = await client.query(
        `SELECT id, payload
         FROM outbox_events
         WHERE idempotency_key_hash = $1`,
        [idempotencyKeyHash],
      );
      const existing = rows[0];
      if (existing.payload.requestHash !== requestHash) {
        const error = new Error(
          "Idempotency-Key was already used with a different job request",
        );
        error.statusCode = 409;
        throw error;
      }
      await client.query("COMMIT");
      transactionStarted = false;
      return {
        eventId: String(existing.id),
        jobs: existing.payload.jobs,
        duplicateRequest: true,
      };
    }

    await client.query("COMMIT");
    transactionStarted = false;
    return {
      eventId: String(inserted[0].id),
      jobs: normalizedJobs,
      duplicateRequest: false,
    };
  } catch (error) {
    if (transactionStarted) {
      try {
        await client.query("ROLLBACK");
      } catch (rollbackError) {
        console.error("[Employee job request] Rollback failed:", rollbackError);
      }
    }
    throw error;
  } finally {
    client.release();
  }
}

function getSubmittedJobIds(eventId, jobs) {
  return jobs.map((job, index) => ({
    jobId: `outbox-${eventId}-${index}`,
    type: job.type,
    employeeId: job.employeeId,
  }));
}

module.exports = {
  submitEmployeeJobRequest,
  getSubmittedJobIds,
};
