const { employeeQueue } = require("../config/employeeQueue");
const { pool } = require("../config/db");
const {
  getFailedEmployeeJobOperations,
} = require("./employeeJobOperations");

async function getEmployeeJob(jobId) {
  const job = await employeeQueue.getJob(jobId);
  if (!job) {
    const { rows } = await pool.query(
      `SELECT job_id AS id,
              job_data AS data,
              status AS state,
              result AS returnvalue,
              last_error AS "failedReason",
              attempts AS "attemptsMade",
              created_at AS timestamp,
              completed_at AS "finishedOn",
              failed_at AS "failedAt"
       FROM employee_job_operations
       WHERE job_id = $1`,
      [jobId],
    );
    return rows[0] || null;
  }

  const state = await job.getState();
  return {
    id: job.id,
    name: job.name,
    data: job.data,
    state,
    returnvalue: job.returnvalue,
    failedReason: job.failedReason,
    attemptsMade: job.attemptsMade,
    timestamp: job.timestamp,
    processedOn: job.processedOn,
    finishedOn: job.finishedOn,
  };
}

async function getEmployeeJobState(jobId) {
  const job = await employeeQueue.getJob(jobId);
  if (job) {
    return job.getState();
  }
  const { rows } = await pool.query(
    "SELECT status FROM employee_job_operations WHERE job_id = $1",
    [jobId],
  );
  return rows[0]?.status || null;
}

async function getEmployeeQueueCounts() {
  const [counts, failures] = await Promise.all([
    employeeQueue.getJobCounts("waiting", "active", "completed", "failed"),
    pool.query(
      "SELECT COUNT(*)::INTEGER AS count FROM employee_job_operations WHERE status = 'failed'",
    ),
  ]);
  return { ...counts, durableFailed: failures.rows[0].count };
}

async function getFailedEmployeeJobs() {
  return getFailedEmployeeJobOperations();
}

module.exports = {
  getEmployeeJob,
  getEmployeeJobState,
  getEmployeeQueueCounts,
  getFailedEmployeeJobs,
};
