const ONBOARDING_ORCHESTRATION_QUEUE = "employee-onboarding";

const ONBOARDING_TASKS = Object.freeze({
  PDF: "employee-pdf",
  EMAIL: "welcome-email",
  ACCOUNT: "employee-account",
  MANAGER: "manager-notification",
});
const ONBOARDING_REMINDER_TASK = "onboarding-reminder";

const ONBOARDING_TASK_TYPES = Object.freeze(Object.values(ONBOARDING_TASKS));

function getOnboardingQueueName(taskType, priority) {
  if (!ONBOARDING_TASK_TYPES.includes(taskType)) {
    throw new Error(`Unsupported onboarding task type: ${taskType}`);
  }
  const lane = priority === "critical" ? "critical" : "standard";
  return `onboarding-${taskType}-${lane}`;
}

function getOnboardingWorkerName(taskType, priority) {
  return `${taskType}:${priority === "critical" ? "critical" : "standard"}`;
}

module.exports = {
  ONBOARDING_ORCHESTRATION_QUEUE,
  ONBOARDING_TASKS,
  ONBOARDING_TASK_TYPES,
  ONBOARDING_REMINDER_TASK,
  getOnboardingQueueName,
  getOnboardingWorkerName,
};
