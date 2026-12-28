const { UnrecoverableError } = require("bullmq");
const { pool } = require("../config/db");
const {
  ONBOARDING_ORCHESTRATION_QUEUE,
  ONBOARDING_REMINDER_TASK,
} = require("../config/onboardingQueueConstants");
const {
  completeEmployeeJobOperation,
  failEmployeeJobOperation,
  releaseEmployeeJobOperation,
  startEmployeeJobOperation,
} = require("./employeeJobOperations");
const {
  completeSkippedOnboardingReminder,
  getOnboardingWorkflowStatus,
  updateOnboardingWorkflowFromOperations,
} = require("./onboardingState");
const {
  createSimulatedEmployeeAccount,
  generateOnboardingPdf,
  sendOnboardingWelcomeEmail,
  sendSimulatedManagerNotification,
  sendSimulatedOnboardingReminder,
} = require("./onboardingProviders");

const providerByTask = new Map([
  ["employee-pdf", generateOnboardingPdf],
  ["welcome-email", sendOnboardingWelcomeEmail],
  ["employee-account", createSimulatedEmployeeAccount],
  ["manager-notification", sendSimulatedManagerNotification],
  [ONBOARDING_REMINDER_TASK, sendSimulatedOnboardingReminder],
]);

function getTaskTimeoutMs() {
  const raw = process.env.ONBOARDING_TASK_TIMEOUT_MS;
  const timeoutMs = raw === undefined || raw === "" ? 20_000 : Number(raw);
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 1) {
    throw new UnrecoverableError(
      "ONBOARDING_TASK_TIMEOUT_MS must be a positive integer",
    );
  }
  return timeoutMs;
}

function validateTask(job) {
  const data = job.data || {};
  const employeeId = Number(data.employeeId);
  if (!Number.isSafeInteger(employeeId) || employeeId < 1) {
    throw new UnrecoverableError(
      "Onboarding task requires a positive integer employeeId",
    );
  }
  if (!providerByTask.has(data.taskType)) {
    throw new UnrecoverableError(
      `Unsupported onboarding task type: ${data.taskType}`,
    );
  }
  if (typeof data.workflowId !== "string" || !data.workflowId) {
    throw new UnrecoverableError("Onboarding task requires workflowId");
  }
  if (
    data.taskType === "welcome-email" &&
    (typeof data.email !== "string" || !data.email.trim())
  ) {
    throw new UnrecoverableError("Welcome-email task requires employee email");
  }
  if (
    ["manager-notification", ONBOARDING_REMINDER_TASK].includes(data.taskType) &&
    (typeof data.managerEmail !== "string" || !data.managerEmail.trim())
  ) {
    throw new UnrecoverableError(
      "Manager-notification task requires configured manager email",
    );
  }
  return { ...data, employeeId };
}

async function persistInvalidOnboardingJob(job, error) {
  const { rows } = await pool.query(
    `UPDATE employee_job_operations
     SET status = 'failed',
         locked_by = NULL,
         locked_until = NULL,
         failure_class = 'permanent',
         last_error = $2,
         failed_at = NOW(),
         updated_at = NOW()
     WHERE job_id = $1
       AND status <> 'completed'
     RETURNING onboarding_workflow_id`,
    [String(job.id), String(error.message || error)],
  );
  const workflowId = rows[0]?.onboarding_workflow_id || job.data?.workflowId;
  if (typeof workflowId === "string") {
    await updateOnboardingWorkflowFromOperations(workflowId);
  }
}

async function processOnboardingTask(job, workerName) {
  let data;
  let timeoutMs;
  try {
    data = validateTask(job);
    timeoutMs = getTaskTimeoutMs();
  } catch (error) {
    await persistInvalidOnboardingJob(job, error);
    throw error;
  }
  const startedAt = Date.now();
  const taskName = data.taskType;
  console.log(
    `[Onboarding worker ${workerName}] Start workload=${taskName} employeeId=${data.employeeId} workflowId=${data.workflowId} jobId=${job.id} pid=${process.pid} startedAt=${new Date(startedAt).toISOString()}`,
  );

  const { operation, claimToken, alreadyCompleted, alreadyFailed } =
    await startEmployeeJobOperation(job);
  if (alreadyCompleted) {
    await updateOnboardingWorkflowFromOperations(data.workflowId);
    console.log(
      `[Onboarding worker ${workerName}] Reused completed operation workload=${taskName} jobId=${job.id}.`,
    );
    return operation.result;
  }
  if (alreadyFailed) {
    throw new UnrecoverableError(
      operation.last_error || `Onboarding task ${job.id} previously failed`,
    );
  }

  await updateOnboardingWorkflowFromOperations(data.workflowId);
  if (data.taskType === ONBOARDING_REMINDER_TASK) {
    const workflowStatus = await getOnboardingWorkflowStatus(data.workflowId);
    if (workflowStatus === "completed") {
      const result = {
        status: "skipped",
        reason: "onboarding-already-completed",
        simulated: true,
      };
      await completeEmployeeJobOperation(job.id, claimToken, result, {
        durationMs: 0,
      });
      return result;
    }
  }
  const controller = new AbortController();
  let timeoutHandle;
  const timeout = new Promise((resolve, reject) => {
    timeoutHandle = setTimeout(() => {
      const error = new Error(
        `Onboarding task timed out after ${timeoutMs}ms`,
      );
      controller.abort(error);
      reject(error);
    }, timeoutMs);
  });

  try {
    const provider = providerByTask.get(taskName);
    const providerCall = provider({
      ...data,
      attempt: Number(job.attemptsMade || 0),
      idempotencyKey: operation.provider_idempotency_key,
      signal: controller.signal,
    });
    const result = await Promise.race([providerCall, timeout]);
    const durationMs = Date.now() - startedAt;
    await completeEmployeeJobOperation(job.id, claimToken, result, {
      durationMs,
    });
    await updateOnboardingWorkflowFromOperations(data.workflowId);
    console.log(
      `[Onboarding worker ${workerName}] Complete workload=${taskName} employeeId=${data.employeeId} workflowId=${data.workflowId} jobId=${job.id} pid=${process.pid} completedAt=${new Date().toISOString()} durationMs=${durationMs}`,
    );
    return result;
  } catch (error) {
    const permanent = error.permanent === true;
    const finalAttempt =
      Number(job.attemptsMade || 0) + 1 >= Number(job.opts.attempts || 1);
    if (permanent || finalAttempt) {
      await failEmployeeJobOperation(
        job.id,
        claimToken,
        error,
        permanent ? "permanent" : "exhausted",
      );
      await updateOnboardingWorkflowFromOperations(data.workflowId);
      if (permanent) {
        throw new UnrecoverableError(error.message);
      }
    } else {
      await releaseEmployeeJobOperation(job.id, claimToken, error);
      await updateOnboardingWorkflowFromOperations(data.workflowId);
    }
    throw error;
  } finally {
    clearTimeout(timeoutHandle);
  }
}

async function processOnboardingParent(job) {
  if (typeof job.data?.workflowId !== "string") {
    throw new UnrecoverableError("Onboarding parent requires workflowId");
  }
  const status = await updateOnboardingWorkflowFromOperations(
    job.data.workflowId,
    { completeWhenAllSucceeded: true },
  );
  if (status !== "completed") {
    throw new UnrecoverableError(
      `Onboarding workflow ${job.data.workflowId} cannot complete while status is ${status}`,
    );
  }
  await completeSkippedOnboardingReminder(job.data.workflowId);
  console.log(
    `[Onboarding orchestration] Completed workflow=${job.data.workflowId} eventId=${job.data.eventId} jobId=${job.id} pid=${process.pid}.`,
  );
  return {
    workflowId: job.data.workflowId,
    employeeId: job.data.employeeId,
    status,
  };
}

function createOnboardingProcessor(workerName) {
  if (workerName === ONBOARDING_ORCHESTRATION_QUEUE) {
    return (job) =>
      job.name === "Send onboarding reminder"
        ? processOnboardingTask(job, workerName)
        : processOnboardingParent(job);
  }
  return (job) => processOnboardingTask(job, workerName);
}

module.exports = {
  createOnboardingProcessor,
  processOnboardingParent,
  processOnboardingTask,
};
