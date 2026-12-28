const { randomUUID } = require("node:crypto");
const {
  ONBOARDING_REMINDER_TASK,
  ONBOARDING_TASK_TYPES,
} = require("../config/onboardingQueueConstants");

const ONBOARDING_PRIORITY = Object.freeze({
  CRITICAL: "critical",
  NORMAL: "normal",
  BULK: "bulk",
});

function getActiveWorkflowLimit() {
  const raw = process.env.ONBOARDING_MAX_ACTIVE_WORKFLOWS;
  const limit = raw === undefined || raw === "" ? 1000 : Number(raw);
  if (!Number.isSafeInteger(limit) || limit < 1) {
    throw new Error("ONBOARDING_MAX_ACTIVE_WORKFLOWS must be a positive integer");
  }
  return limit;
}

function isOnboardingPriority(priority) {
  return Object.values(ONBOARDING_PRIORITY).includes(priority);
}

async function lockOnboardingAdmission(client) {
  await client.query("SELECT pg_advisory_xact_lock($1, $2)", [53117, 7]);
}

function getLocalDateTimeParts(date, timeZone) {
  const parts = new Intl.DateTimeFormat("en-US", {
    timeZone,
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hourCycle: "h23",
  }).formatToParts(date);
  return Object.fromEntries(
    parts
      .filter((part) => part.type !== "literal")
      .map((part) => [part.type, Number(part.value)]),
  );
}

function getNextBusinessReminderAt(now = new Date(), timeZone) {
  const localNow = getLocalDateTimeParts(now, timeZone);
  const nextLocalDate = new Date(
    Date.UTC(localNow.year, localNow.month - 1, localNow.day + 1),
  );
  while ([0, 6].includes(nextLocalDate.getUTCDay())) {
    nextLocalDate.setUTCDate(nextLocalDate.getUTCDate() + 1);
  }
  const target = {
    year: nextLocalDate.getUTCFullYear(),
    month: nextLocalDate.getUTCMonth() + 1,
    day: nextLocalDate.getUTCDate(),
    hour: 9,
    minute: 0,
    second: 0,
  };
  const targetAsUtc = Date.UTC(
    target.year,
    target.month - 1,
    target.day,
    target.hour,
    target.minute,
    target.second,
  );
  let timestamp = targetAsUtc;
  for (let attempt = 0; attempt < 3; attempt += 1) {
    const observed = getLocalDateTimeParts(new Date(timestamp), timeZone);
    const observedAsUtc = Date.UTC(
      observed.year,
      observed.month - 1,
      observed.day,
      observed.hour,
      observed.minute,
      observed.second,
    );
    timestamp += targetAsUtc - observedAsUtc;
  }
  return new Date(timestamp);
}

async function assertOnboardingAdmission(
  client,
  incomingCount = 1,
  { lockAlreadyAcquired = false } = {},
) {
  if (!Number.isSafeInteger(incomingCount) || incomingCount < 1) {
    throw new Error("incomingCount must be a positive integer");
  }

  const limit = getActiveWorkflowLimit();
  if (!lockAlreadyAcquired) {
    await lockOnboardingAdmission(client);
  }
  const { rows } = await client.query(
    `SELECT COUNT(*)::INTEGER AS count
     FROM employee_onboarding_workflows
     WHERE status IN ('pending', 'processing')`,
  );
  const activeCount = rows[0].count;
  if (activeCount + incomingCount > limit) {
    const error = new Error(
      `Onboarding admission limit reached (${activeCount}/${limit} active workflows)`,
    );
    error.statusCode = 429;
    throw error;
  }
}

async function createOnboardingRequest(client, employee, priority = "normal") {
  if (!isOnboardingPriority(priority)) {
    const error = new Error("onboardingPriority must be critical, normal, or bulk");
    error.statusCode = 400;
    throw error;
  }

  const workflowId = randomUUID();
  const businessTimezone = process.env.ONBOARDING_TIME_ZONE || "UTC";
  const reminderDueAt = getNextBusinessReminderAt(
    new Date(),
    businessTimezone,
  );
  const managerEmail =
    process.env.ONBOARDING_MANAGER_EMAIL || "manager@example.test";
  const { rows: eventRows } = await client.query(
    `INSERT INTO outbox_events (
       event_type,
       aggregate_type,
       aggregate_id,
       payload
     )
     VALUES (
       'ONBOARDING_REQUESTED',
       'employee_onboarding',
       $1,
       $2::jsonb
     )
     RETURNING id`,
    [
      employee.id,
      JSON.stringify({
        workflowId,
        employeeId: Number(employee.id),
        name: employee.name,
        email: employee.email,
        priority,
        managerEmail,
        reminderDueAt: reminderDueAt.toISOString(),
        businessTimezone,
      }),
    ],
  );
  const eventId = String(eventRows[0].id);

  await client.query(
    `INSERT INTO employee_onboarding_workflows (
       id,
       employee_id,
       outbox_event_id,
       priority,
       reminder_due_at,
       business_timezone
     )
     VALUES ($1, $2, $3, $4, $5, $6)`,
    [
      workflowId,
      employee.id,
      eventId,
      priority,
      reminderDueAt.toISOString(),
      businessTimezone,
    ],
  );

  const operationRows = [
    ...ONBOARDING_TASK_TYPES,
    ONBOARDING_REMINDER_TASK,
  ].map((taskType) => {
    const jobId = `onboarding-${eventId}-${taskType}`;
    const jobData = {
      workflowId,
      eventId,
      employeeId: Number(employee.id),
      name: employee.name,
      email: employee.email,
      managerEmail,
      priority,
      taskType,
      ...(taskType === ONBOARDING_REMINDER_TASK
        ? {
            reminderDueAt: reminderDueAt.toISOString(),
            businessTimezone,
          }
        : {}),
    };
    return {
      jobId,
      taskType,
      jobData,
    };
  });

  for (const operation of operationRows) {
    await client.query(
      `INSERT INTO employee_job_operations (
         job_id,
         employee_id,
         job_type,
         job_data,
         provider_idempotency_key,
         onboarding_workflow_id,
         status
       )
       VALUES ($1, $2, $3, $4::jsonb, $1, $5, 'pending')`,
      [
        operation.jobId,
        employee.id,
        operation.taskType,
        JSON.stringify(operation.jobData),
        workflowId,
      ],
    );
  }

  return { workflowId, eventId };
}

module.exports = {
  ONBOARDING_PRIORITY,
  ONBOARDING_TASK_TYPES,
  assertOnboardingAdmission,
  createOnboardingRequest,
  isOnboardingPriority,
  lockOnboardingAdmission,
  getNextBusinessReminderAt,
};
