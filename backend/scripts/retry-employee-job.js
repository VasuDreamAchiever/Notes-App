require("dotenv").config({
  path: require("path").join(__dirname, "..", ".env"),
});

const { employeeQueue, closeEmployeeQueue } = require("../config/employeeQueue");
const { pool, connectDB } = require("../config/db");
const {
  prepareEmployeeJobOperationRetry,
} = require("../services/employeeJobOperations");
const { EMPLOYEE_JOB_TYPES } = require("../config/employeeQueueConstants");

async function retryEmployeeJob(jobId) {
  if (!jobId) {
    throw new Error("Usage: npm run employee-jobs:retry -- <jobId>");
  }

  await connectDB();
  await employeeQueue.waitUntilReady();
  const operation = await prepareEmployeeJobOperationRetry(jobId);
  const existing = await employeeQueue.getJob(jobId);

  if (existing) {
    const state = await existing.getState();
    if (state === "failed") {
      await existing.retry("failed");
      return;
    }
    if (["waiting", "active", "delayed", "waiting-children"].includes(state)) {
      console.log(`[Employee job recovery] Job ${jobId} is already ${state}.`);
      return;
    }
    if (state === "completed") {
      await existing.remove();
    }
  }

  const names = {
    [EMPLOYEE_JOB_TYPES.PDF]: "Generate employee PDF",
    [EMPLOYEE_JOB_TYPES.WELCOME_EMAIL]: "Send welcome email",
  };
  await employeeQueue.add(names[operation.job_type], operation.job_data, {
    jobId,
  });
}

retryEmployeeJob(process.argv[2])
  .then(() => {
    console.log(`[Employee job recovery] Retry submitted for ${process.argv[2]}.`);
  })
  .catch((error) => {
    console.error("[Employee job recovery] Retry failed:", error);
    process.exitCode = 1;
  })
  .finally(async () => {
    try {
      await closeEmployeeQueue();
    } catch (error) {
      console.error("[Employee job recovery] BullMQ shutdown failed:", error);
      process.exitCode = 1;
    }
    try {
      await pool.end();
    } catch (error) {
      console.error("[Employee job recovery] PostgreSQL shutdown failed:", error);
      process.exitCode = 1;
    }
  });
