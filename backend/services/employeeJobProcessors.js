const { UnrecoverableError } = require("bullmq");
const { EMPLOYEE_JOB_TYPES } = require("../config/employeeQueueConstants");
const {
  completeEmployeeJobOperation,
  failEmployeeJobOperation,
  releaseEmployeeJobOperation,
  startEmployeeJobOperation,
} = require("./employeeJobOperations");
const {
  generateEmployeePdf,
  sendWelcomeEmail,
} = require("./employeeJobProviders");

function validateEmployeeJob(job) {
  const { employeeId, name, email, type } = job.data || {};
  if (!Number.isSafeInteger(Number(employeeId)) || Number(employeeId) < 1) {
    throw new UnrecoverableError(
      "Employee job requires a positive integer employeeId",
    );
  }
  if (
    type === EMPLOYEE_JOB_TYPES.WELCOME_EMAIL &&
    (typeof email !== "string" || !email.trim())
  ) {
    throw new UnrecoverableError(
      "Welcome email job requires a recipient email",
    );
  }
  if (type === EMPLOYEE_JOB_TYPES.PDF && typeof name !== "string") {
    throw new UnrecoverableError("Employee PDF job requires an employee name");
  }
  if (!Object.values(EMPLOYEE_JOB_TYPES).includes(type)) {
    throw new UnrecoverableError(`Unsupported employee job type: ${type}`);
  }
  return { employeeId: Number(employeeId), name, email, type };
}

function getJobTimeoutMs() {
  const raw = process.env.EMPLOYEE_JOB_TIMEOUT_MS;
  const timeoutMs = raw === undefined || raw === "" ? 20_000 : Number(raw);
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 1) {
    throw new UnrecoverableError(
      "EMPLOYEE_JOB_TIMEOUT_MS must be a positive integer",
    );
  }
  return timeoutMs;
}

async function processEmployeeJob(job) {
  const employee = validateEmployeeJob(job);
  const startedAt = new Date();
  const startTime = Date.now();
  const jobType =
    employee.type === EMPLOYEE_JOB_TYPES.PDF ? "PDF" : "Welcome email";
  const timeoutMs = getJobTimeoutMs();
  console.log(
    `[Employee jobs] ${jobType} start employeeId=${employee.employeeId} recipient=${employee.email || "-"} jobId=${job.id} pid=${process.pid} startedAt=${startedAt.toISOString()}`,
  );

  const {
    operation,
    claimToken,
    alreadyCompleted,
    alreadyFailed,
  } = await startEmployeeJobOperation(job);
  if (alreadyCompleted) {
    console.log(
      `[Employee jobs] Reused stored result for completed job ${job.id}.`,
    );
    return operation.result;
  }
  if (alreadyFailed) {
    throw new UnrecoverableError(
      operation.last_error || `Job ${job.id} previously failed`,
    );
  }

  const controller = new AbortController();
  let timeoutHandle;
  const timeout = new Promise((resolve, reject) => {
    timeoutHandle = setTimeout(() => {
      const error = new Error(`Employee job timed out after ${timeoutMs}ms`);
      controller.abort(error);
      reject(error);
    }, timeoutMs);
  });

  try {
    const providerArguments = {
      ...employee,
      idempotencyKey: operation.provider_idempotency_key,
      signal: controller.signal,
    };
    const providerCall =
      employee.type === EMPLOYEE_JOB_TYPES.PDF
        ? generateEmployeePdf(providerArguments)
        : sendWelcomeEmail(providerArguments);
    const result = await Promise.race([providerCall, timeout]);
    await completeEmployeeJobOperation(job.id, claimToken, result);

    const durationMs = Date.now() - startTime;
    console.log(
      `[Employee jobs] ${jobType} complete employeeId=${employee.employeeId} recipient=${employee.email || "-"} jobId=${job.id} pid=${process.pid} completedAt=${new Date().toISOString()} durationMs=${durationMs}`,
    );
    return result;
  } catch (error) {
    const permanent = error.permanent === true;
    const finalAttempt =
      (job.attemptsMade || 0) + 1 >= (job.opts.attempts || 1);
    if (permanent || finalAttempt) {
      await failEmployeeJobOperation(job.id, claimToken, error);
      if (permanent) {
        throw new UnrecoverableError(error.message);
      }
    } else {
      await releaseEmployeeJobOperation(job.id, claimToken, error);
    }
    throw error;
  } finally {
    clearTimeout(timeoutHandle);
  }
}

module.exports = {
  processEmployeeJob,
};
