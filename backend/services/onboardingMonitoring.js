const { pool } = require("../config/db");
const {
  getAllOnboardingQueueNames,
  getOnboardingQueue,
} = require("../config/onboardingQueues");
const { ONBOARDING_ORCHESTRATION_QUEUE } = require("../config/onboardingQueueConstants");

const TASK_TYPES = [
  "employee-pdf",
  "welcome-email",
  "employee-account",
  "manager-notification",
];

function getConfiguredConcurrency(taskType, lane) {
  const prefixByTask = {
    "employee-pdf": ["ONBOARDING_PDF", 2],
    "welcome-email": ["ONBOARDING_EMAIL", 5],
    "employee-account": ["ONBOARDING_ACCOUNT", 3],
    "manager-notification": ["ONBOARDING_MANAGER", 2],
  };
  if (taskType === ONBOARDING_ORCHESTRATION_QUEUE) {
    const raw = process.env.ONBOARDING_ORCHESTRATION_WORKER_CONCURRENCY;
    return Number(raw || 2);
  }
  const [prefix, fallback] = prefixByTask[taskType];
  const raw = process.env[`${prefix}_WORKER_CONCURRENCY`];
  return Number(raw || fallback);
}

async function getQueueMetrics(queueName, workloadType, lane) {
  const queue = getOnboardingQueue(queueName);
  const [counts, sample, workerProcessCount, globalConcurrency, globalRateLimit] =
    await Promise.all([
      queue.getJobCounts(
        "waiting",
        "active",
        "completed",
        "failed",
        "delayed",
        "waiting-children",
      ),
      queue.getWaiting(0, 999),
      queue.getWorkersCount(),
      queue.getGlobalConcurrency(),
      queue.getGlobalRateLimit(),
    ]);
  const oldestWaitingTimestamp = sample.reduce(
    (oldest, job) => Math.min(oldest, Number(job.timestamp || Date.now())),
    Number.POSITIVE_INFINITY,
  );
  return {
    queue: queueName,
    workloadType,
    lane,
    ...counts,
    localConcurrency: getConfiguredConcurrency(workloadType, lane),
    workerProcessCount,
    globalConcurrency,
    globalRateLimit,
    oldestWaitingJobAgeMs: Number.isFinite(oldestWaitingTimestamp)
      ? Math.max(0, Date.now() - oldestWaitingTimestamp)
      : null,
  };
}

async function getOnboardingMetrics() {
  const [workflowCounts, taskMetrics, queueMetrics] = await Promise.all([
    pool.query(
      `SELECT status, COUNT(*)::INTEGER AS count
       FROM employee_onboarding_workflows
       GROUP BY status`,
    ),
    pool.query(
      `SELECT job_type AS workload_type,
              ROUND(AVG(duration_ms))::INTEGER AS average_duration_ms,
              COUNT(*) FILTER (
                WHERE completed_at >= NOW() - INTERVAL '1 minute'
              )::INTEGER AS completed_last_minute
       FROM employee_job_operations
       WHERE onboarding_workflow_id IS NOT NULL
       GROUP BY job_type
       ORDER BY job_type`,
    ),
    Promise.all(
      getAllOnboardingQueueNames().map((queueName) => {
        const parts = queueName.split("-");
        if (queueName === ONBOARDING_ORCHESTRATION_QUEUE) {
          return getQueueMetrics(queueName, queueName, "orchestration");
        }
        const lane = parts.pop();
        const taskType = parts.slice(1).join("-");
        return getQueueMetrics(queueName, taskType, lane);
      }),
    ),
  ]);

  const workflows = Object.fromEntries(
    workflowCounts.rows.map((row) => [row.status, row.count]),
  );
  const tasks = Object.fromEntries(
    taskMetrics.rows.map((row) => [
      row.workload_type,
      {
        averageDurationMs: row.average_duration_ms,
        completedLastMinute: row.completed_last_minute,
      },
    ]),
  );
  return {
    workflows: {
      total: Object.values(workflows).reduce((total, count) => total + count, 0),
      pending: workflows.pending || 0,
      processing: workflows.processing || 0,
      completed: workflows.completed || 0,
      failed: workflows.failed || 0,
      actionRequired: workflows.action_required || 0,
    },
    tasks,
    queues: queueMetrics,
    throughputPerMinute: Object.values(tasks).reduce(
      (total, task) => total + task.completedLastMinute,
      0,
    ),
  };
}

async function getOnboardingWorkflow(workflowId) {
  const { rows } = await pool.query(
    `SELECT id,
            employee_id AS "employeeId",
            outbox_event_id AS "eventId",
            priority,
            status,
            reminder_due_at AS "reminderDueAt",
            business_timezone AS "businessTimezone",
            last_error AS "lastError",
            requested_at AS "requestedAt",
            updated_at AS "updatedAt",
            completed_at AS "completedAt",
            failed_at AS "failedAt"
     FROM employee_onboarding_workflows
     WHERE id = $1`,
    [workflowId],
  );
  if (rows.length === 0) {
    return null;
  }
  const { rows: tasks } = await pool.query(
    `SELECT job_id AS "jobId",
            job_type AS "taskType",
            status,
            attempts,
            result,
            last_error AS "lastError",
            failure_class AS "failureClass",
            duration_ms AS "durationMs",
            completed_at AS "completedAt",
            failed_at AS "failedAt"
     FROM employee_job_operations
     WHERE onboarding_workflow_id = $1
     ORDER BY job_type`,
    [workflowId],
  );
  return { ...rows[0], tasks };
}

module.exports = {
  getOnboardingMetrics,
  getOnboardingWorkflow,
};
