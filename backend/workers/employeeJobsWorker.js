require("dotenv").config({
  path: require("path").join(__dirname, "..", ".env"),
});

const os = require("node:os");
const { Worker } = require("bullmq");
const {
  EMPLOYEE_QUEUE_NAME,
  EMPLOYEE_JOB_TYPES,
} = require("../config/employeeQueueConstants");
const {
  employeeQueue,
  closeEmployeeQueue,
} = require("../config/employeeQueue");
const {
  createQueueConnection,
} = require("../config/employeeQueueRedis");
const { connectDB, pool } = require("../config/db");
const {
  recordTerminalEmployeeJobFailure,
} = require("../services/employeeJobOperations");
const { processEmployeeJob } = require("../services/employeeJobProcessors");

function getPositiveInteger(name, fallback) {
  const raw = process.env[name];
  const value = raw === undefined || raw === "" ? fallback : Number(raw);
  if (!Number.isSafeInteger(value) || value < 1) {
    throw new Error(`${name} must be a positive integer`);
  }
  return value;
}

const concurrency = getPositiveInteger("EMPLOYEE_WORKER_CONCURRENCY", 1);
const jobTimeoutMs = getPositiveInteger("EMPLOYEE_JOB_TIMEOUT_MS", 20_000);
const lockDurationMs = getPositiveInteger(
  "EMPLOYEE_JOB_LOCK_DURATION_MS",
  60_000,
);
if (lockDurationMs <= jobTimeoutMs) {
  throw new Error(
    "EMPLOYEE_JOB_LOCK_DURATION_MS must exceed EMPLOYEE_JOB_TIMEOUT_MS",
  );
}
const workerId = `${os.hostname()}:${process.pid}`;
const workerConnection = createQueueConnection("employee-jobs-worker");
const worker = new Worker(EMPLOYEE_QUEUE_NAME, processEmployeeJob, {
  connection: workerConnection,
  concurrency,
  lockDuration: lockDurationMs,
  maxStalledCount: getPositiveInteger("EMPLOYEE_JOB_MAX_STALLED_COUNT", 2),
});

const pendingFailureWrites = new Set();
let failureSyncTimer;
let failureSyncPromise;

worker.on("completed", (job) => {
  console.log(`[Employee worker ${workerId}] Completed job ${job.id}.`);
});
worker.on("failed", (job, error) => {
  console.error(
    `[Employee worker ${workerId}] Job ${job?.id || "unknown"} failed:`,
    error,
  );
  if (
    !job ||
    !Number.isSafeInteger(Number(job.data?.employeeId)) ||
    Number(job.data.employeeId) < 1 ||
    !Object.values(EMPLOYEE_JOB_TYPES).includes(job.data.type)
  ) {
    return;
  }

  const write = (async () => {
    let delayMs = 1000;
    for (let attempt = 1; attempt <= 5; attempt += 1) {
      try {
        if ((await job.getState()) === "failed") {
          await recordTerminalEmployeeJobFailure(job, error);
        }
        return;
      } catch (writeError) {
        if (attempt === 5) {
          throw writeError;
        }
        console.error(
          `[Employee worker ${workerId}] Terminal failure persistence attempt ${attempt} failed for job ${job.id}; retrying:`,
          writeError,
        );
        await new Promise((resolve) => setTimeout(resolve, delayMs));
        delayMs *= 2;
      }
    }
  })()
    .catch((writeError) => {
      console.error(
        `[Employee worker ${workerId}] Could not persist terminal failure for job ${job.id}:`,
        writeError,
      );
      process.exitCode = 1;
    })
    .finally(() => pendingFailureWrites.delete(write));
  pendingFailureWrites.add(write);
});
worker.on("stalled", (jobId) => {
  console.warn(`[Employee worker ${workerId}] Job ${jobId} stalled; BullMQ will recover it.`);
});
worker.on("error", (error) => {
  console.error(`[Employee worker ${workerId}] Redis error:`, error);
});

async function syncRetainedFailures() {
  let start = 0;
  const pageSize = 100;
  let recorded = 0;
  for (;;) {
    const jobs = await employeeQueue.getFailed(start, start + pageSize - 1);
    for (const job of jobs) {
      if (
        !Number.isSafeInteger(Number(job.data?.employeeId)) ||
        (await job.getState()) !== "failed"
      ) {
        continue;
      }
      await recordTerminalEmployeeJobFailure(
        job,
        new Error(job.failedReason || "Job exhausted its BullMQ attempts"),
      );
      recorded += 1;
    }
    if (jobs.length < pageSize) {
      break;
    }
    start += jobs.length;
  }
  if (recorded > 0) {
    console.log(
      `[Employee worker ${workerId}] Reconciled ${recorded} retained failed job(s) to PostgreSQL.`,
    );
  }
}

function scheduleFailureSync() {
  if (failureSyncPromise) {
    return failureSyncPromise;
  }
  failureSyncPromise = syncRetainedFailures()
    .catch((error) => {
      console.error(
        `[Employee worker ${workerId}] Failed-job reconciliation failed; it will retry:`,
        error,
      );
    })
    .finally(() => {
      failureSyncPromise = null;
    });
  return failureSyncPromise;
}

let closing = false;
async function shutdown(signal) {
  if (closing) {
    return;
  }
  closing = true;
  clearInterval(failureSyncTimer);
  console.log(`[Employee worker ${workerId}] Received ${signal}; draining active jobs.`);
  try {
    await worker.close();
  } catch (error) {
    console.error(`[Employee worker ${workerId}] Shutdown failed:`, error);
    process.exitCode = 1;
  }
  if (failureSyncPromise) {
    await failureSyncPromise;
  }
  await Promise.all([...pendingFailureWrites]);
  try {
    if (workerConnection.status !== "end") {
      await workerConnection.quit();
    }
  } catch (error) {
    console.error(
      `[Employee worker ${workerId}] Redis shutdown failed:`,
      error,
    );
    process.exitCode = 1;
  }
  try {
    await closeEmployeeQueue();
  } catch (error) {
    console.error(
      `[Employee worker ${workerId}] BullMQ queue shutdown failed:`,
      error,
    );
    process.exitCode = 1;
  }
  try {
    await pool.end();
  } catch (error) {
    console.error(
      `[Employee worker ${workerId}] PostgreSQL shutdown failed:`,
      error,
    );
    process.exitCode = 1;
  }
  console.log(`[Employee worker ${workerId}] Closed.`);
}

process.once("SIGINT", () => shutdown("SIGINT"));
process.once("SIGTERM", () => shutdown("SIGTERM"));

connectDB()
  .then(() => worker.waitUntilReady())
  .then(async () => {
    await scheduleFailureSync();
    failureSyncTimer = setInterval(scheduleFailureSync, 60_000);
    console.log(
      `[Employee worker ${workerId}] Ready; concurrency=${concurrency}.`,
    );
  })
  .catch(async (error) => {
    console.error(`[Employee worker ${workerId}] Startup failed:`, error);
    process.exitCode = 1;
    await shutdown("startup failure");
  });
