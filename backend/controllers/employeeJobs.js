const { pool } = require("../config/db");
const { EMPLOYEE_JOB_TYPES } = require("../config/employeeQueueConstants");
const {
  submitEmployeeJobRequest,
  getSubmittedJobIds,
} = require("../services/employeeJobRequestSubmission");
const {
  getEmployeeJob,
  getEmployeeJobState,
  getEmployeeQueueCounts,
  getFailedEmployeeJobs,
} = require("../services/employeeJobMonitoring");
const {
  getOnboardingMetrics,
  getOnboardingWorkflow,
} = require("../services/onboardingMonitoring");
const { retryOnboardingTask } = require("../services/onboardingRecovery");

const supportedJobTypes = new Set(Object.values(EMPLOYEE_JOB_TYPES));

function isValidJobRequest(job) {
  return (
    job &&
    typeof job === "object" &&
    Number.isSafeInteger(job.employeeId) &&
    job.employeeId > 0 &&
    supportedJobTypes.has(job.type)
  );
}

async function loadEmployees(jobs) {
  const ids = [...new Set(jobs.map((job) => job.employeeId))];
  const { rows } = await pool.query(
    `SELECT id, name, email
     FROM employees
     WHERE id = ANY($1::integer[])`,
    [ids],
  );
  const employees = new Map(rows.map((employee) => [employee.id, employee]));
  const missingId = ids.find((id) => !employees.has(id));
  if (missingId !== undefined) {
    const error = new Error(`Employee ${missingId} was not found`);
    error.statusCode = 404;
    throw error;
  }
  return employees;
}

async function submitJob(req, res) {
  const job = req.body;
  if (!isValidJobRequest(job)) {
    return res.status(400).json({
      message: `Provide a positive employeeId and type (${[...supportedJobTypes].join(", ")})`,
    });
  }

  try {
    const employees = await loadEmployees([job]);
    const request = await submitEmployeeJobRequest(
      [{ type: job.type, employee: employees.get(job.employeeId) }],
      req.get("Idempotency-Key"),
    );
    const [submitted] = getSubmittedJobIds(request.eventId, request.jobs);
    return res.status(202).json({
      eventId: request.eventId,
      ...submitted,
      state: "accepted",
      duplicateRequest: request.duplicateRequest,
    });
  } catch (error) {
    return res.status(error.statusCode || 503).json({
      message: "Unable to accept employee job request",
      error: error.message,
    });
  }
}

async function submitBulkJobs(req, res) {
  const jobs = req.body?.jobs;
  if (
    !Array.isArray(jobs) ||
    jobs.length === 0 ||
    jobs.length > 100 ||
    !jobs.every(isValidJobRequest)
  ) {
    return res.status(400).json({
      message:
        "jobs must contain between 1 and 100 items with a positive employeeId and supported type",
    });
  }

  try {
    const employees = await loadEmployees(jobs);
    const request = await submitEmployeeJobRequest(
      jobs.map((job) => ({
        type: job.type,
        employee: employees.get(job.employeeId),
      })),
      req.get("Idempotency-Key"),
    );
    const submittedJobs = getSubmittedJobIds(request.eventId, request.jobs);
    return res.status(202).json({
      eventId: request.eventId,
      count: submittedJobs.length,
      duplicateRequest: request.duplicateRequest,
      jobs: submittedJobs.map((job) => ({ ...job, state: "accepted" })),
    });
  } catch (error) {
    return res.status(error.statusCode || 503).json({
      message: "Unable to accept employee job request",
      error: error.message,
    });
  }
}

async function getJob(req, res) {
  try {
    const job = await getEmployeeJob(req.params.jobId);
    if (!job) {
      return res.status(404).json({ message: "Job not found" });
    }
    return res.json(job);
  } catch (error) {
    return res.status(503).json({
      message: "Unable to retrieve employee job",
      error: error.message,
    });
  }
}

async function getJobState(req, res) {
  try {
    const state = await getEmployeeJobState(req.params.jobId);
    if (state === null) {
      return res.status(404).json({ message: "Job not found" });
    }
    return res.json({ jobId: req.params.jobId, state });
  } catch (error) {
    return res.status(503).json({
      message: "Unable to retrieve employee job state",
      error: error.message,
    });
  }
}

async function getQueueStats(req, res) {
  try {
    return res.json(await getEmployeeQueueCounts());
  } catch (error) {
    return res.status(503).json({
      message: "Unable to retrieve employee queue statistics",
      error: error.message,
    });
  }
}

async function getFailedJobs(req, res) {
  try {
    return res.json(await getFailedEmployeeJobs());
  } catch (error) {
    return res.status(503).json({
      message: "Unable to retrieve durable employee job failures",
      error: error.message,
    });
  }
}

async function getOnboardingStats(req, res) {
  try {
    return res.json(await getOnboardingMetrics());
  } catch (error) {
    return res.status(503).json({
      message: "Unable to retrieve onboarding metrics",
      error: error.message,
    });
  }
}

async function getOnboardingWorkflowById(req, res) {
  if (
    !/^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(
      req.params.workflowId,
    )
  ) {
    return res.status(400).json({ message: "Invalid onboarding workflow ID" });
  }
  try {
    const workflow = await getOnboardingWorkflow(req.params.workflowId);
    if (!workflow) {
      return res.status(404).json({ message: "Onboarding workflow not found" });
    }
    return res.json(workflow);
  } catch (error) {
    return res.status(503).json({
      message: "Unable to retrieve onboarding workflow",
      error: error.message,
    });
  }
}

async function retryOnboardingWorkflowTask(req, res) {
  if (
    !/^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(
      req.params.workflowId,
    )
  ) {
    return res.status(400).json({ message: "Invalid onboarding workflow ID" });
  }
  try {
    const result = await retryOnboardingTask(
      req.params.workflowId,
      req.params.taskType,
    );
    return res.status(202).json(result);
  } catch (error) {
    return res.status(error.statusCode || 503).json({
      message: "Unable to retry onboarding task",
      error: error.message,
    });
  }
}

module.exports = {
  submitJob,
  submitBulkJobs,
  getJob,
  getJobState,
  getQueueStats,
  getFailedJobs,
  getOnboardingStats,
  getOnboardingWorkflowById,
  retryOnboardingWorkflowTask,
};
