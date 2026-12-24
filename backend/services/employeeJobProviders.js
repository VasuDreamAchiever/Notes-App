const { createHash } = require("node:crypto");

class EmployeeJobProviderError extends Error {
  constructor(message, { permanent = false, cause } = {}) {
    super(message);
    this.name = "EmployeeJobProviderError";
    this.permanent = permanent;
    if (cause) {
      this.cause = cause;
    }
  }
}

function delay(milliseconds, signal) {
  return new Promise((resolve, reject) => {
    if (signal.aborted) {
      reject(signal.reason || new Error("Job was aborted"));
      return;
    }
    const timeout = setTimeout(() => {
      signal.removeEventListener("abort", abort);
      resolve();
    }, milliseconds);
    const abort = () => {
      clearTimeout(timeout);
      reject(signal.reason || new Error("Job was aborted"));
    };
    signal.addEventListener("abort", abort, { once: true });
  });
}

function getDelay(name, fallback) {
  const raw = process.env[name];
  if (raw === undefined || raw === "") {
    return fallback;
  }
  const milliseconds = Number(raw);
  if (!Number.isSafeInteger(milliseconds) || milliseconds < 0) {
    throw new EmployeeJobProviderError(
      `${name} must be a non-negative integer`,
      { permanent: true },
    );
  }
  return milliseconds;
}

function createMockProviderRequestId(idempotencyKey) {
  return createHash("sha256")
    .update(idempotencyKey)
    .digest("hex")
    .slice(0, 20);
}

async function generateEmployeePdf({
  employeeId,
  name,
  idempotencyKey,
  signal,
}) {
  const delayMs = getDelay("PDF_GENERATION_DELAY_MS", 2500);
  await delay(delayMs, signal);
  return {
    employeeId,
    reportName: `employee-${employeeId}-report.pdf`,
    status: "generated",
    simulated: true,
    providerRequestId: createMockProviderRequestId(idempotencyKey),
    subjectName: name,
  };
}

async function sendWelcomeEmail({
  employeeId,
  email,
  idempotencyKey,
  signal,
}) {
  const delayMs = getDelay("WELCOME_EMAIL_DELAY_MS", 1500);
  await delay(delayMs, signal);
  return {
    employeeId,
    recipient: email,
    status: "delivered",
    simulated: true,
    providerRequestId: createMockProviderRequestId(idempotencyKey),
  };
}

module.exports = {
  EmployeeJobProviderError,
  generateEmployeePdf,
  sendWelcomeEmail,
};
