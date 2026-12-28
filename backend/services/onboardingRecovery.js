const { pool } = require("../config/db");
const { getOnboardingQueue } = require("../config/onboardingQueues");
const {
  ONBOARDING_ORCHESTRATION_QUEUE,
  ONBOARDING_REMINDER_TASK,
  ONBOARDING_TASK_TYPES,
  getOnboardingQueueName,
} = require("../config/onboardingQueueConstants");
const { enqueueEmployeeOnboardingFlow } = require("./onboardingFlowProducer");
const { updateOnboardingWorkflowFromOperations } = require("./onboardingState");

async function resetOnboardingTaskForRetry(workflowId, taskType) {
  const client = await pool.connect();
  let transactionStarted = false;
  try {
    await client.query("BEGIN");
    transactionStarted = true;
    const { rows } = await client.query(
      `SELECT w.id AS "workflowId",
              w.status AS "workflowStatus",
              w.priority,
              w.outbox_event_id AS "eventId",
              o.job_id AS "jobId",
              o.status AS "taskStatus",
              o.locked_until AS "lockedUntil"
       FROM employee_onboarding_workflows w
       JOIN employee_job_operations o
         ON o.onboarding_workflow_id = w.id
       WHERE w.id = $1
         AND o.job_type = $2
       FOR UPDATE OF w, o`,
      [workflowId, taskType],
    );
    if (rows.length === 0) {
      const error = new Error(
        `Onboarding task ${taskType} was not found for workflow ${workflowId}`,
      );
      error.statusCode = 404;
      throw error;
    }

    const operation = rows[0];
    if (
      operation.workflowStatus === "completed" &&
      taskType !== ONBOARDING_REMINDER_TASK
    ) {
      const error = new Error("A completed onboarding workflow cannot be retried");
      error.statusCode = 409;
      throw error;
    }
    const expiredProcessingLease =
      operation.taskStatus === "processing" &&
      operation.lockedUntil &&
      new Date(operation.lockedUntil) < new Date();
    if (
      !["failed", "pending"].includes(operation.taskStatus) &&
      !expiredProcessingLease
    ) {
      const error = new Error(
        `Onboarding task cannot be retried while it is ${operation.taskStatus}`,
      );
      error.statusCode = 409;
      throw error;
    }

    await client.query(
      `UPDATE employee_job_operations
       SET status = 'pending',
           locked_by = NULL,
           locked_until = NULL,
           last_error = NULL,
           failure_class = NULL,
           failed_at = NULL,
           updated_at = NOW()
       WHERE job_id = $1`,
      [operation.jobId],
    );
    if (taskType !== ONBOARDING_REMINDER_TASK) {
      await client.query(
        `UPDATE employee_onboarding_workflows
         SET status = 'processing',
             last_error = NULL,
             failed_at = NULL,
             updated_at = NOW()
         WHERE id = $1`,
        [workflowId],
      );
    }
    await client.query("COMMIT");
    transactionStarted = false;
    return operation;
  } catch (error) {
    if (transactionStarted) {
      try {
        await client.query("ROLLBACK");
      } catch (rollbackError) {
        console.error("[Onboarding recovery] Rollback failed:", rollbackError);
      }
    }
    throw error;
  } finally {
    client.release();
  }
}

async function retryOnboardingTask(workflowId, taskType) {
  if (taskType === "orchestration") {
    const { rows } = await pool.query(
      `SELECT w.status AS "workflowStatus",
              w.outbox_event_id AS "eventId",
              e.*
       FROM employee_onboarding_workflows w
       JOIN outbox_events e ON e.id = w.outbox_event_id
       WHERE w.id = $1`,
      [workflowId],
    );
    if (rows.length === 0) {
      const error = new Error(`Onboarding workflow ${workflowId} was not found`);
      error.statusCode = 404;
      throw error;
    }
    if (rows[0].workflowStatus === "completed") {
      const error = new Error("A completed onboarding workflow cannot be retried");
      error.statusCode = 409;
      throw error;
    }

    const { rows: failedTasks } = await pool.query(
      `SELECT job_type
       FROM employee_job_operations
       WHERE onboarding_workflow_id = $1
         AND status = 'failed'`,
      [workflowId],
    );
    if (failedTasks.length > 0) {
      const error = new Error(
        "Retry failed child tasks before retrying onboarding orchestration",
      );
      error.statusCode = 409;
      throw error;
    }

    const parentJobId = `onboarding-${rows[0].eventId}-parent`;
    const parentQueue = getOnboardingQueue(ONBOARDING_ORCHESTRATION_QUEUE);
    const parent = await parentQueue.getJob(parentJobId);
    if (parent) {
      const state = await parent.getState();
      if (state === "failed") {
        await parent.retry("failed");
        return { jobId: parentJobId, state: "retrying" };
      }
      if (["waiting", "active", "delayed", "waiting-children"].includes(state)) {
        return { jobId: parentJobId, state };
      }
      if (state === "completed") {
        const status = await updateOnboardingWorkflowFromOperations(workflowId, {
          completeWhenAllSucceeded: true,
        });
        if (status === "completed") {
          return { jobId: parentJobId, state: "completed" };
        }
        const error = new Error(
          "BullMQ reports onboarding complete while PostgreSQL does not",
        );
        error.statusCode = 409;
        throw error;
      }
    }

    await pool.query(
      `UPDATE employee_onboarding_workflows
       SET status = 'processing',
           last_error = NULL,
           failed_at = NULL,
           updated_at = NOW()
       WHERE id = $1`,
      [workflowId],
    );
    await enqueueEmployeeOnboardingFlow(rows[0]);
    return { jobId: parentJobId, state: "requeued-flow" };
  }

  if (
    !ONBOARDING_TASK_TYPES.includes(taskType) &&
    taskType !== ONBOARDING_REMINDER_TASK
  ) {
    const error = new Error("Unsupported onboarding task type");
    error.statusCode = 400;
    throw error;
  }
  const { rows: candidates } = await pool.query(
    `SELECT o.job_id AS "jobId",
            o.status AS "taskStatus",
            o.locked_until AS "lockedUntil",
            w.priority,
            w.status AS "workflowStatus"
     FROM employee_onboarding_workflows w
     JOIN employee_job_operations o
       ON o.onboarding_workflow_id = w.id
     WHERE w.id = $1
       AND o.job_type = $2`,
    [workflowId, taskType],
  );
  if (candidates.length === 0) {
    const error = new Error(
      `Onboarding task ${taskType} was not found for workflow ${workflowId}`,
    );
    error.statusCode = 404;
    throw error;
  }
  const candidate = candidates[0];
  if (candidate.taskStatus === "completed") {
    return { jobId: candidate.jobId, state: "completed" };
  }
  if (
    candidate.workflowStatus === "completed" &&
    taskType !== ONBOARDING_REMINDER_TASK
  ) {
    return { jobId: candidate.jobId, state: "completed" };
  }
  const queueName =
    taskType === ONBOARDING_REMINDER_TASK
      ? ONBOARDING_ORCHESTRATION_QUEUE
      : getOnboardingQueueName(taskType, candidate.priority);
  const queue = getOnboardingQueue(queueName);
  const existingJob = await queue.getJob(candidate.jobId);
  if (existingJob) {
    const existingState = await existingJob.getState();
    if (existingState === "completed") {
      const error = new Error(
        "BullMQ reports this task completed while PostgreSQL does not; reconcile before retrying",
      );
      error.statusCode = 409;
      throw error;
    }
    if (["waiting", "active", "delayed", "waiting-children"].includes(existingState)) {
      if (candidate.taskStatus === "failed") {
        const error = new Error(
          "Task operation is failed while its BullMQ job is still active; wait for its terminal state",
        );
        error.statusCode = 409;
        throw error;
      }
      return { jobId: candidate.jobId, state: existingState };
    }
  }

  const operation = await resetOnboardingTaskForRetry(workflowId, taskType);
  const job = await queue.getJob(operation.jobId);
  if (job) {
    const state = await job.getState();
    if (state === "failed") {
      await job.retry("failed");
      return { jobId: operation.jobId, state: "retrying" };
    }
  }

  const { rows } = await pool.query(
    `SELECT e.*
     FROM employee_onboarding_workflows w
     JOIN outbox_events e ON e.id = w.outbox_event_id
     WHERE w.id = $1`,
    [workflowId],
  );
  if (rows.length === 0) {
    throw new Error(`Onboarding outbox event for workflow ${workflowId} was not found`);
  }
  await enqueueEmployeeOnboardingFlow(rows[0]);
  return { jobId: operation.jobId, state: "requeued-flow" };
}

module.exports = {
  retryOnboardingTask,
};
