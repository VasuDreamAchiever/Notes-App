const { EmployeeJobProviderError } = require("./employeeJobProviders");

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

function delay(milliseconds, signal) {
  return new Promise((resolve, reject) => {
    if (signal.aborted) {
      reject(signal.reason || new Error("Onboarding task was aborted"));
      return;
    }

    const timeout = setTimeout(() => {
      signal.removeEventListener("abort", abort);
      resolve();
    }, milliseconds);
    const abort = () => {
      clearTimeout(timeout);
      reject(signal.reason || new Error("Onboarding task was aborted"));
    };
    signal.addEventListener("abort", abort, { once: true });
  });
}

function taskKey(taskType) {
  return taskType
    .replace(/^employee-/, "")
    .replace(/-([a-z])/g, (_, character) => character.toUpperCase())
    .replace(/-([a-z])/g, (_, character) => character.toUpperCase());
}

function getFailureMode(taskType) {
  const key =
    taskType === "onboarding-reminder"
      ? "REMINDER"
      : taskKey(taskType).replace(/([A-Z])/g, "_$1").toUpperCase();
  const mode = process.env[`ONBOARDING_${key}_FAILURE_MODE`] || "none";
  if (!["none", "transient", "permanent"].includes(mode)) {
    throw new EmployeeJobProviderError(
      `ONBOARDING_${key}_FAILURE_MODE must be none, transient, or permanent`,
      { permanent: true },
    );
  }
  return mode;
}

async function simulateProvider({
  taskType,
  delayVariable,
  delayFallback,
  attempt,
  signal,
  idempotencyKey,
  result,
}) {
  const mode = getFailureMode(taskType);
  if (mode === "permanent") {
    throw new EmployeeJobProviderError(
      `Simulated permanent ${taskType} provider rejection`,
      { permanent: true },
    );
  }
  if (mode === "transient" && attempt === 0) {
    throw new EmployeeJobProviderError(
      `Simulated transient ${taskType} provider failure`,
    );
  }

  await delay(getDelay(delayVariable, delayFallback), signal);
  return {
    ...result,
    status: "completed",
    simulated: true,
    providerIdempotencyKey: idempotencyKey,
  };
}

function generateOnboardingPdf(data) {
  return simulateProvider({
    taskType: "employee-pdf",
    delayVariable: "PDF_GENERATION_DELAY_MS",
    delayFallback: 2500,
    ...data,
    result: {
      employeeId: data.employeeId,
      reportName: `employee-${data.employeeId}-onboarding.pdf`,
    },
  });
}

function sendOnboardingWelcomeEmail(data) {
  return simulateProvider({
    taskType: "welcome-email",
    delayVariable: "WELCOME_EMAIL_DELAY_MS",
    delayFallback: 1500,
    ...data,
    result: {
      employeeId: data.employeeId,
      recipient: data.email,
    },
  });
}

function createSimulatedEmployeeAccount(data) {
  return simulateProvider({
    taskType: "employee-account",
    delayVariable: "ACCOUNT_CREATION_DELAY_MS",
    delayFallback: 1000,
    ...data,
    result: {
      employeeId: data.employeeId,
      accountReference: `mock-account-${data.employeeId}`,
    },
  });
}

function sendSimulatedManagerNotification(data) {
  return simulateProvider({
    taskType: "manager-notification",
    delayVariable: "MANAGER_NOTIFICATION_DELAY_MS",
    delayFallback: 750,
    ...data,
    result: {
      employeeId: data.employeeId,
      recipient: data.managerEmail,
      notificationReference: `mock-manager-notification-${data.employeeId}`,
    },
  });
}

function sendSimulatedOnboardingReminder(data) {
  return simulateProvider({
    taskType: "onboarding-reminder",
    delayVariable: "ONBOARDING_REMINDER_DELAY_MS",
    delayFallback: 500,
    ...data,
    result: {
      employeeId: data.employeeId,
      recipient: data.managerEmail,
      reminderReference: `mock-onboarding-reminder-${data.employeeId}`,
    },
  });
}

module.exports = {
  generateOnboardingPdf,
  sendOnboardingWelcomeEmail,
  createSimulatedEmployeeAccount,
  sendSimulatedManagerNotification,
  sendSimulatedOnboardingReminder,
};
