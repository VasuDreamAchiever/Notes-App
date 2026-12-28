require("dotenv").config({
  path: require("path").join(__dirname, "..", ".env"),
});

const os = require("node:os");
const { Worker } = require("bullmq");
const { pool, connectDB } = require("../config/db");
const { createQueueConnection } = require("../config/employeeQueueRedis");
const { createOnboardingQueue } = require("../config/onboardingQueues");
const {
  ONBOARDING_ORCHESTRATION_QUEUE,
  ONBOARDING_REMINDER_TASK,
  ONBOARDING_TASK_TYPES,
  getOnboardingQueueName,
  getOnboardingWorkerName,
} = require("../config/onboardingQueueConstants");
const { createOnboardingProcessor } = require("../services/onboardingProcessors");
const ONBOARDING_OPERATION_TYPES = [
  ...ONBOARDING_TASK_TYPES,
  ONBOARDING_REMINDER_TASK,
];
const {
  recordTerminalEmployeeJobFailure,
} = require("../services/employeeJobOperations");
const {
  getOnboardingOutboxEvent,
  getOnboardingReminderOperation,
  listOnboardingWorkflowsNeedingReconciliation,
  markOnboardingParentFailed,
  updateOnboardingWorkflowFromOperations,
} = require("../services/onboardingState");

function getPositiveInteger(name, fallback) {
  const raw = process.env[name];
  const value = raw === undefined || raw === "" ? fallback : Number(raw);
  if (!Number.isSafeInteger(value) || value < 1) {
    throw new Error(`${name} must be a positive integer`);
  }
  return value;
}

function getRateLimit(prefix, fallbackMax) {
  const rawMax = process.env[`${prefix}_RATE_LIMIT_MAX`];
  const max = rawMax === undefined || rawMax === "" ? fallbackMax : Number(rawMax);
  if (!Number.isSafeInteger(max) || max < 0) {
    throw new Error(`${prefix}_RATE_LIMIT_MAX must be a non-negative integer`);
  }
  if (max === 0) {
    return null;
  }
  const durationName = `${prefix}_RATE_LIMIT_DURATION_MS`;
  const duration =
    process.env[durationName] ||
    process.env.ONBOARDING_RATE_LIMIT_DURATION_MS;
  return {
    max,
    duration: duration
      ? getPositiveInteger(durationName, Number(duration))
      : 1000,
  };
}

function resolveWorkerConfig() {
  const workerType = process.env.ONBOARDING_WORKER_TYPE;
  const lane = process.env.ONBOARDING_WORKER_LANE || "standard";
  if (!["critical", "standard"].includes(lane)) {
    throw new Error("ONBOARDING_WORKER_LANE must be critical or standard");
  }

  if (workerType === "orchestration") {
    return {
      queueName: ONBOARDING_ORCHESTRATION_QUEUE,
      workerName: ONBOARDING_ORCHESTRATION_QUEUE,
      workerType,
      prefix: "ONBOARDING_ORCHESTRATION",
      defaultConcurrency: 2,
      defaultRateLimit: 10,
    };
  }
  if (!ONBOARDING_TASK_TYPES.includes(workerType)) {
    throw new Error(
      "ONBOARDING_WORKER_TYPE must be orchestration or a configured onboarding task type",
    );
  }

  const prefixes = {
    "employee-pdf": ["ONBOARDING_PDF", 2],
    "welcome-email": ["ONBOARDING_EMAIL", 5],
    "employee-account": ["ONBOARDING_ACCOUNT", 3],
    "manager-notification": ["ONBOARDING_MANAGER", 2],
  };
  const [prefix, defaultConcurrency] = prefixes[workerType];
  return {
    queueName: getOnboardingQueueName(workerType, lane === "critical" ? "critical" : "normal"),
    workerName: getOnboardingWorkerName(workerType, lane),
    workerType,
    lane,
    prefix,
    defaultConcurrency,
    defaultRateLimit: {
      "employee-pdf": 4,
      "welcome-email": 5,
      "employee-account": 3,
      "manager-notification": 2,
    }[workerType],
  };
}

const config = resolveWorkerConfig();
const concurrency = getPositiveInteger(
  `${config.prefix}_WORKER_CONCURRENCY`,
  config.defaultConcurrency,
);
const globalConcurrency = getPositiveInteger(
  `${config.prefix}_${process.env.ONBOARDING_WORKER_LANE === "critical" ? "CRITICAL" : "STANDARD"}_GLOBAL_CONCURRENCY`,
  10,
);
const lockDurationMs = getPositiveInteger(
  "ONBOARDING_JOB_LOCK_DURATION_MS",
  60_000,
);
const taskTimeoutMs = getPositiveInteger("ONBOARDING_TASK_TIMEOUT_MS", 20_000);
if (lockDurationMs <= taskTimeoutMs) {
  throw new Error(
    "ONBOARDING_JOB_LOCK_DURATION_MS must exceed ONBOARDING_TASK_TIMEOUT_MS",
  );
}

const connection = createQueueConnection(`worker-${config.workerName}`);
const queueHandle = createOnboardingQueue(config.queueName);
const rateLimit = getRateLimit(config.prefix, config.defaultRateLimit);
const worker = new Worker(
  config.queueName,
  createOnboardingProcessor(config.workerName),
  {
    connection,
    concurrency,
    lockDuration: lockDurationMs,
    maxStalledCount: getPositiveInteger("EMPLOYEE_JOB_MAX_STALLED_COUNT", 2),
  },
);

const workerId = `${os.hostname()}:${process.pid}`;
const pendingFailureWrites = new Set();
let failureSyncTimer;
let reconciliationTimer;
let failureSyncPromise;
let reconciliationPromise;

worker.on("completed", (job) => {
  console.log(
    `[Onboarding worker ${workerId}] Completed workload=${job.data?.taskType || "orchestration"} jobId=${job.id}.`,
  );
});
worker.on("failed", (job, error) => {
  console.error(
    `[Onboarding worker ${workerId}] Failed workload=${job?.data?.taskType || "orchestration"} jobId=${job?.id || "unknown"}:`,
    error,
  );
  if (!job) {
    return;
  }
  const write = (async () => {
    let delayMs = 1000;
    for (let attempt = 1; attempt <= 5; attempt += 1) {
      try {
        if ((await job.getState()) !== "failed") {
          return;
        }
        if (ONBOARDING_OPERATION_TYPES.includes(job.data?.taskType)) {
          await recordTerminalEmployeeJobFailure(job, error);
          await updateOnboardingWorkflowFromOperations(job.data.workflowId);
        } else if (
          job.name === "Complete employee onboarding" &&
          typeof job.data?.workflowId === "string"
        ) {
          await markOnboardingParentFailed(job.data.workflowId, error);
        }
        return;
      } catch (writeError) {
        if (attempt === 5) {
          throw writeError;
        }
        console.error(
          `[Onboarding worker ${workerId}] Failure persistence attempt ${attempt} failed for ${job.id}; retrying:`,
          writeError,
        );
        await new Promise((resolve) => setTimeout(resolve, delayMs));
        delayMs *= 2;
      }
    }
  })()
    .catch((writeError) => {
      console.error(
        `[Onboarding worker ${workerId}] Could not persist terminal failure for ${job.id}:`,
        writeError,
      );
      process.exitCode = 1;
    })
    .finally(() => pendingFailureWrites.delete(write));
  pendingFailureWrites.add(write);
});
worker.on("stalled", (jobId) => {
  console.warn(`[Onboarding worker ${workerId}] Job ${jobId} stalled; BullMQ will recover it.`);
});
worker.on("error", (error) => {
  console.error(`[Onboarding worker ${workerId}] Redis error:`, error);
});

async function syncRetainedFailures() {
  let start = 0;
  const pageSize = 100;
  for (;;) {
    const jobs = await queueHandle.queue.getFailed(start, start + pageSize - 1);
    for (const job of jobs) {
      if ((await job.getState()) !== "failed") {
        continue;
      }
      if (ONBOARDING_OPERATION_TYPES.includes(job.data?.taskType)) {
        await recordTerminalEmployeeJobFailure(
          job,
          new Error(job.failedReason || "Onboarding task exhausted retries"),
        );
        await updateOnboardingWorkflowFromOperations(job.data.workflowId);
      } else if (
        job.name === "Complete employee onboarding" &&
        typeof job.data?.workflowId === "string"
      ) {
        await markOnboardingParentFailed(
          job.data.workflowId,
          new Error(job.failedReason || "Onboarding parent exhausted retries"),
        );
      }
    }
    if (jobs.length < pageSize) {
      break;
    }
    start += jobs.length;
  }
}

function scheduleFailureSync() {
  if (failureSyncPromise) {
    return failureSyncPromise;
  }
  failureSyncPromise = syncRetainedFailures()
    .catch((error) => {
      console.error(
        `[Onboarding worker ${workerId}] Failed-job reconciliation failed; it will retry:`,
        error,
      );
    })
    .finally(() => {
      failureSyncPromise = null;
    });
  return failureSyncPromise;
}

async function reconcileOnboardingFlows() {
  const workflowIds = await listOnboardingWorkflowsNeedingReconciliation();
  for (const workflowId of workflowIds) {
    const event = await getOnboardingOutboxEvent(workflowId);
    if (!event || event.status !== "processed") {
      continue;
    }
    const reminder = await getOnboardingReminderOperation(workflowId);
    if (
      reminder &&
      (reminder.status === "pending" ||
        (reminder.status === "processing" &&
          reminder.lockedUntil &&
          new Date(reminder.lockedUntil) < new Date()))
    ) {
      const reminderJob = await queueHandle.queue.getJob(reminder.jobId);
      if (!reminderJob) {
        const { ensureOnboardingReminder } = require("../services/onboardingFlowProducer");
        await ensureOnboardingReminder(event);
      }
    }

    const parentJobId = `onboarding-${event.id}-parent`;
    const parent = await queueHandle.queue.getJob(parentJobId);
    if (parent) {
      const state = await parent.getState();
      if (state === "failed") {
        await markOnboardingParentFailed(
          workflowId,
          new Error(parent.failedReason || "Onboarding parent exhausted retries"),
        );
      } else if (state === "completed") {
        await updateOnboardingWorkflowFromOperations(workflowId, {
          completeWhenAllSucceeded: true,
        });
      }
      continue;
    }

    const { enqueueEmployeeOnboardingFlow } = require("../services/onboardingFlowProducer");
    await enqueueEmployeeOnboardingFlow(event);
  }
}

function scheduleWorkflowReconciliation() {
  if (reconciliationPromise) {
    return reconciliationPromise;
  }
  reconciliationPromise = reconcileOnboardingFlows()
    .catch((error) => {
      console.error(
        `[Onboarding worker ${workerId}] Workflow reconciliation failed; it will retry:`,
        error,
      );
    })
    .finally(() => {
      reconciliationPromise = null;
    });
  return reconciliationPromise;
}

let closing = false;
async function shutdown(signal) {
  if (closing) {
    return;
  }
  closing = true;
  clearInterval(failureSyncTimer);
  clearInterval(reconciliationTimer);
  console.log(
    `[Onboarding worker ${workerId}] Received ${signal}; draining ${config.workerName}.`,
  );
  try {
    await worker.close();
  } catch (error) {
    console.error(`[Onboarding worker ${workerId}] Worker close failed:`, error);
    process.exitCode = 1;
  }
  if (failureSyncPromise) {
    await failureSyncPromise;
  }
  if (reconciliationPromise) {
    await reconciliationPromise;
  }
  await Promise.all([...pendingFailureWrites]);
  try {
    await queueHandle.close();
  } catch (error) {
    console.error(`[Onboarding worker ${workerId}] Queue close failed:`, error);
    process.exitCode = 1;
  }
  if (config.workerType === "orchestration") {
    try {
      const { closeOnboardingFlowProducer } = require("../services/onboardingFlowProducer");
      await closeOnboardingFlowProducer();
    } catch (error) {
      console.error(
        `[Onboarding worker ${workerId}] FlowProducer close failed:`,
        error,
      );
      process.exitCode = 1;
    }
  }
  try {
    if (connection.status !== "end") {
      await connection.quit();
    }
  } catch (error) {
    console.error(`[Onboarding worker ${workerId}] Redis close failed:`, error);
    process.exitCode = 1;
  }
  try {
    await pool.end();
  } catch (error) {
    console.error(`[Onboarding worker ${workerId}] PostgreSQL close failed:`, error);
    process.exitCode = 1;
  }
}

process.once("SIGINT", () => shutdown("SIGINT"));
process.once("SIGTERM", () => shutdown("SIGTERM"));

connectDB()
  .then(async () => {
    await queueHandle.queue.setGlobalConcurrency(globalConcurrency);
    if (rateLimit) {
      await queueHandle.queue.setGlobalRateLimit(
        rateLimit.max,
        rateLimit.duration,
      );
    } else {
      await queueHandle.queue.removeGlobalRateLimit();
    }
  })
  .then(() => worker.waitUntilReady())
  .then(async () => {
    await scheduleFailureSync();
    failureSyncTimer = setInterval(scheduleFailureSync, 60_000);
    if (config.workerType === "orchestration") {
      await scheduleWorkflowReconciliation();
      reconciliationTimer = setInterval(scheduleWorkflowReconciliation, 30_000);
    }
    console.log(
      `[Onboarding worker ${workerId}] Ready worker=${config.workerName} queue=${config.queueName} concurrency=${concurrency} globalConcurrency=${globalConcurrency} globalRateLimit=${rateLimit ? `${rateLimit.max}/${rateLimit.duration}ms` : "disabled"}.`,
    );
  })
  .catch(async (error) => {
    console.error(`[Onboarding worker ${workerId}] Startup failed:`, error);
    process.exitCode = 1;
    await shutdown("startup failure");
  });
