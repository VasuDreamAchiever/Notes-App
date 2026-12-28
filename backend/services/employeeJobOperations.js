const { randomUUID } = require("node:crypto");
const { pool } = require("../config/db");

const OPERATION_LEASE_MS = Number(
  process.env.ONBOARDING_JOB_LOCK_DURATION_MS ||
    process.env.EMPLOYEE_JOB_LOCK_DURATION_MS ||
    60_000,
);
const OPERATION_POLL_MS = 250;

if (!Number.isSafeInteger(OPERATION_LEASE_MS) || OPERATION_LEASE_MS < 1) {
  throw new Error("EMPLOYEE_JOB_LOCK_DURATION_MS must be a positive integer");
}

function wait(milliseconds) {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}

async function startEmployeeJobOperation(job) {
  const employeeId = Number(job.data.employeeId);
  const jobType = job.data.type || job.data.taskType;
  if (
    !Number.isSafeInteger(employeeId) ||
    employeeId < 1 ||
    typeof jobType !== "string" ||
    !jobType
  ) {
    throw new Error(
      `Employee job ${job.id} is missing a valid employeeId or job type`,
    );
  }
  const claimToken = randomUUID();
  for (;;) {
    const { rows: claimed } = await pool.query(
      `INSERT INTO employee_job_operations (
         job_id,
         employee_id,
         job_type,
         job_data,
         provider_idempotency_key,
         status,
         attempts,
         locked_by,
         locked_until
       )
       VALUES (
         $1, $2, $3, $4::jsonb, $1, 'processing', 1, $5,
         NOW() + ($6::double precision * INTERVAL '1 millisecond')
       )
       ON CONFLICT (job_id) DO UPDATE
       SET status = 'processing',
           attempts = employee_job_operations.attempts + 1,
           locked_by = EXCLUDED.locked_by,
           locked_until = EXCLUDED.locked_until,
           last_error = NULL,
           updated_at = NOW()
       WHERE employee_job_operations.status = 'pending'
          OR (
            employee_job_operations.status = 'processing'
            AND employee_job_operations.locked_until < NOW()
          )
       RETURNING *`,
      [
        String(job.id),
        employeeId,
        jobType,
        JSON.stringify(job.data),
        claimToken,
        OPERATION_LEASE_MS,
      ],
    );
    if (claimed.length > 0) {
      return { operation: claimed[0], claimToken };
    }

    const { rows } = await pool.query(
      `SELECT *
       FROM employee_job_operations
       WHERE job_id = $1`,
      [String(job.id)],
    );
    const existing = rows[0];
    if (!existing) {
      continue;
    }
    if (existing.status === "completed") {
      return { operation: existing, alreadyCompleted: true };
    }
    if (existing.status === "failed") {
      return { operation: existing, alreadyFailed: true };
    }

    await wait(OPERATION_POLL_MS);
  }
}

async function completeEmployeeJobOperation(
  jobId,
  claimToken,
  result,
  { durationMs } = {},
) {
  const { rowCount } = await pool.query(
    `UPDATE employee_job_operations
     SET status = 'completed',
         result = $3::jsonb,
         duration_ms = $4,
         failure_class = NULL,
         locked_by = NULL,
         locked_until = NULL,
         last_error = NULL,
         completed_at = NOW(),
         updated_at = NOW()
     WHERE job_id = $1
       AND locked_by = $2
       AND status = 'processing'`,
    [String(jobId), claimToken, JSON.stringify(result), durationMs ?? null],
  );
  if (rowCount !== 1) {
    throw new Error(`Worker no longer owns employee job operation ${jobId}`);
  }
}

async function releaseEmployeeJobOperation(jobId, claimToken, error) {
  const { rowCount } = await pool.query(
    `UPDATE employee_job_operations
     SET status = 'pending',
         locked_by = NULL,
         locked_until = NULL,
         last_error = $3,
         updated_at = NOW()
     WHERE job_id = $1
       AND locked_by = $2
       AND status = 'processing'`,
    [String(jobId), claimToken, String(error.message || error)],
  );
  if (rowCount !== 1) {
    throw new Error(`Worker no longer owns employee job operation ${jobId}`);
  }
}

async function failEmployeeJobOperation(
  jobId,
  claimToken,
  error,
  failureClass = "exhausted",
) {
  const { rowCount } = await pool.query(
    `UPDATE employee_job_operations
     SET status = 'failed',
         locked_by = NULL,
         locked_until = NULL,
         last_error = $3,
         failure_class = $4,
         failed_at = NOW(),
         updated_at = NOW()
     WHERE job_id = $1
       AND locked_by = $2
       AND status = 'processing'`,
    [
      String(jobId),
      claimToken,
      String(error.message || error),
      failureClass,
    ],
  );
  if (rowCount !== 1) {
    throw new Error(`Worker no longer owns employee job operation ${jobId}`);
  }
}

async function recordTerminalEmployeeJobFailure(job, error) {
  const employeeId = Number(job.data.employeeId);
  const jobType = job.data.type || job.data.taskType;
  if (
    !Number.isSafeInteger(employeeId) ||
    employeeId < 1 ||
    typeof jobType !== "string" ||
    !jobType
  ) {
    const { rowCount } = await pool.query(
      `UPDATE employee_job_operations
       SET status = 'failed',
           locked_by = NULL,
           locked_until = NULL,
           failure_class = COALESCE(failure_class, 'exhausted'),
           last_error = $2,
           failed_at = NOW(),
           updated_at = NOW()
       WHERE job_id = $1
         AND status <> 'completed'`,
      [String(job.id), String(error.message || error)],
    );
    if (rowCount === 0) {
      throw new Error(`Could not persist terminal job failure ${job.id}`);
    }
    return rowCount;
  }

  const { rowCount } = await pool.query(
    `INSERT INTO employee_job_operations (
       job_id,
       employee_id,
       job_type,
       job_data,
       provider_idempotency_key,
       status,
       attempts,
       last_error,
       failed_at
     )
     VALUES ($1, $2, $3, $4::jsonb, $1, 'failed', $5, $6, NOW())
     ON CONFLICT (job_id) DO UPDATE
     SET status = 'failed',
         locked_by = NULL,
         locked_until = NULL,
         attempts = GREATEST(employee_job_operations.attempts, EXCLUDED.attempts),
         last_error = EXCLUDED.last_error,
         failure_class = COALESCE(employee_job_operations.failure_class, 'exhausted'),
         failed_at = NOW(),
         updated_at = NOW()
     WHERE employee_job_operations.status <> 'completed'`,
    [
      String(job.id),
      Number(job.data.employeeId),
      jobType,
      JSON.stringify(job.data),
      Number(job.attemptsMade || 0),
      String(error.message || error),
    ],
  );
  return rowCount;
}

async function getFailedEmployeeJobOperations(limit = 100) {
  const { rows } = await pool.query(
    `SELECT job_id AS "jobId",
            employee_id AS "employeeId",
            job_type AS "jobType",
            status,
            attempts,
            last_error AS "lastError",
            failed_at AS "failedAt"
     FROM employee_job_operations
     WHERE status = 'failed'
     ORDER BY failed_at DESC
     LIMIT $1`,
    [limit],
  );
  return rows;
}

async function prepareEmployeeJobOperationRetry(jobId) {
  const { rows } = await pool.query(
    `UPDATE employee_job_operations
     SET status = 'pending',
         locked_by = NULL,
         locked_until = NULL,
         last_error = NULL,
         failure_class = NULL,
         failed_at = NULL,
         updated_at = NOW()
     WHERE job_id = $1
       AND status IN ('failed', 'pending')
     RETURNING *`,
    [jobId],
  );
  if (rows.length === 0) {
    const error = new Error(
      `No failed or pending employee job operation exists for ${jobId}`,
    );
    error.statusCode = 404;
    throw error;
  }
  return rows[0];
}

module.exports = {
  startEmployeeJobOperation,
  completeEmployeeJobOperation,
  releaseEmployeeJobOperation,
  failEmployeeJobOperation,
  recordTerminalEmployeeJobFailure,
  getFailedEmployeeJobOperations,
  prepareEmployeeJobOperationRetry,
};
