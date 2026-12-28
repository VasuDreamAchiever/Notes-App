const assert = require("node:assert/strict");
const { test } = require("node:test");

const recordedFailureInserts = [];
const dbPath = require.resolve("../config/db");
require.cache[dbPath] = {
  id: dbPath,
  filename: dbPath,
  loaded: true,
  exports: {
    pool: {
      async query(sql, values) {
        recordedFailureInserts.push({ sql, values });
        return { rowCount: 1 };
      },
    },
  },
};
const {
  recordTerminalEmployeeJobFailure,
} = require("../services/employeeJobOperations");
const {
  ONBOARDING_TASK_TYPES,
  assertOnboardingAdmission,
  createOnboardingRequest,
  getNextBusinessReminderAt,
} = require("../services/employeeOnboarding");
const { buildEmployeeOnboardingFlow } = require("../services/onboardingFlowProducer");
const {
  createSimulatedEmployeeAccount,
  sendOnboardingWelcomeEmail,
} = require("../services/onboardingProviders");

test("employee onboarding request creates required and reminder operations", async () => {
  const statements = [];
  const client = {
    async query(sql, values = []) {
      statements.push({ sql, values });
      if (sql.includes("INSERT INTO outbox_events")) {
        return { rows: [{ id: 72 }] };
      }
      return { rows: [] };
    },
  };
  const result = await createOnboardingRequest(
    client,
    {
      id: 17,
      name: "Test Employee",
      email: "test@example.test",
    },
    "bulk",
  );

  assert.equal(result.eventId, "72");
  assert.match(result.workflowId, /^[0-9a-f-]{36}$/i);
  const operationInserts = statements.filter((entry) =>
    entry.sql.includes("INSERT INTO employee_job_operations"),
  );
  assert.equal(operationInserts.length, 5);
  assert.deepEqual(
    operationInserts.map((entry) => entry.values[2]).sort(),
    [...ONBOARDING_TASK_TYPES, "onboarding-reminder"].sort(),
  );
  assert.ok(
    operationInserts.every((entry) => entry.values[4] === result.workflowId),
  );
});

test("FlowProducer payloads use deterministic IDs and isolate critical tasks", () => {
  const event = {
    id: "72",
    event_type: "ONBOARDING_REQUESTED",
    aggregate_type: "employee_onboarding",
    aggregate_id: 17,
    payload: {
      workflowId: "7b6fc28d-e91f-4fb9-84d0-960d4e5e28b1",
      employeeId: 17,
      name: "Test Employee",
      email: "test@example.test",
      managerEmail: "manager@example.test",
      priority: "critical",
      reminderDueAt: "2026-12-25T03:30:00.000Z",
      businessTimezone: "Asia/Kolkata",
    },
  };
  const first = buildEmployeeOnboardingFlow(event);
  const retry = buildEmployeeOnboardingFlow(event);

  assert.equal(first.opts.jobId, "onboarding-72-parent");
  assert.deepEqual(
    first.children.map((child) => child.opts.jobId),
    retry.children.map((child) => child.opts.jobId),
  );
  assert.equal(first.children.length, 4);
  assert.ok(first.children.every((child) => child.queueName.endsWith("-critical")));
  assert.ok(
    first.children.every((child) => child.data.idempotencyKey === child.opts.jobId),
  );
});

test("transient provider simulation fails once then succeeds with the same key", async () => {
  const previousMode = process.env.ONBOARDING_WELCOME_EMAIL_FAILURE_MODE;
  const previousDelay = process.env.WELCOME_EMAIL_DELAY_MS;
  process.env.ONBOARDING_WELCOME_EMAIL_FAILURE_MODE = "transient";
  process.env.WELCOME_EMAIL_DELAY_MS = "0";
  const args = {
    taskType: "welcome-email",
    employeeId: 17,
    email: "test@example.test",
    idempotencyKey: "onboarding-72-welcome-email",
    attempt: 0,
    signal: new AbortController().signal,
  };

  try {
    await assert.rejects(sendOnboardingWelcomeEmail(args), /transient/);
    const result = await sendOnboardingWelcomeEmail({ ...args, attempt: 1 });
    assert.equal(result.status, "completed");
    assert.equal(result.simulated, true);
    assert.equal(result.providerIdempotencyKey, args.idempotencyKey);
  } finally {
    if (previousMode === undefined) {
      delete process.env.ONBOARDING_WELCOME_EMAIL_FAILURE_MODE;
    } else {
      process.env.ONBOARDING_WELCOME_EMAIL_FAILURE_MODE = previousMode;
    }
    if (previousDelay === undefined) {
      delete process.env.WELCOME_EMAIL_DELAY_MS;
    } else {
      process.env.WELCOME_EMAIL_DELAY_MS = previousDelay;
    }
  }
});

test("account creation and manager notification are simulated only", async () => {
  const previousAccountDelay = process.env.ACCOUNT_CREATION_DELAY_MS;
  const previousManagerDelay = process.env.MANAGER_NOTIFICATION_DELAY_MS;
  const args = {
    employeeId: 17,
    name: "Test Employee",
    email: "test@example.test",
    managerEmail: "manager@example.test",
    idempotencyKey: "mock-key",
    attempt: 0,
    signal: new AbortController().signal,
  };
  process.env.ACCOUNT_CREATION_DELAY_MS = "0";
  process.env.MANAGER_NOTIFICATION_DELAY_MS = "0";
  try {
    const account = await createSimulatedEmployeeAccount({
      ...args,
      taskType: "employee-account",
    });
    const {
      sendSimulatedManagerNotification,
    } = require("../services/onboardingProviders");
    const notification = await sendSimulatedManagerNotification({
      ...args,
      taskType: "manager-notification",
    });

    assert.equal(account.simulated, true);
    assert.equal(account.accountReference, "mock-account-17");
    assert.equal(notification.simulated, true);
    assert.equal(notification.recipient, "manager@example.test");
  } finally {
    if (previousAccountDelay === undefined) {
      delete process.env.ACCOUNT_CREATION_DELAY_MS;
    } else {
      process.env.ACCOUNT_CREATION_DELAY_MS = previousAccountDelay;
    }
    if (previousManagerDelay === undefined) {
      delete process.env.MANAGER_NOTIFICATION_DELAY_MS;
    } else {
      process.env.MANAGER_NOTIFICATION_DELAY_MS = previousManagerDelay;
    }
  }
});

test("admission control rejects without accepting work past its cap", async () => {
  const previousLimit = process.env.ONBOARDING_MAX_ACTIVE_WORKFLOWS;
  process.env.ONBOARDING_MAX_ACTIVE_WORKFLOWS = "2";
  const client = {
    async query(sql) {
      if (sql.includes("COUNT(*)")) {
        return { rows: [{ count: 2 }] };
      }
      return { rows: [] };
    },
  };
  try {
    await assert.rejects(assertOnboardingAdmission(client), (error) => {
      assert.equal(error.statusCode, 429);
      return true;
    });
  } finally {
    if (previousLimit === undefined) {
      delete process.env.ONBOARDING_MAX_ACTIVE_WORKFLOWS;
    } else {
      process.env.ONBOARDING_MAX_ACTIVE_WORKFLOWS = previousLimit;
    }
  }
});

test("reminders are scheduled for 9 AM in the configured business timezone", () => {
  const now = new Date("2026-12-24T06:00:00.000Z");
  const reminder = getNextBusinessReminderAt(now, "Asia/Kolkata");
  const localTime = new Intl.DateTimeFormat("en-GB", {
    timeZone: "Asia/Kolkata",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    hourCycle: "h23",
  }).format(reminder);

  assert.equal(localTime, "25/12/2026, 09:00");

  const saturday = getNextBusinessReminderAt(
    new Date("2026-12-26T06:00:00.000Z"),
    "Asia/Kolkata",
  );
  const nextBusinessDay = new Intl.DateTimeFormat("en-GB", {
    timeZone: "Asia/Kolkata",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    hourCycle: "h23",
  }).format(saturday);
  assert.equal(nextBusinessDay, "28/12/2026, 09:00");
});

test("terminal onboarding failures persist taskType as the durable job type", async () => {
  await recordTerminalEmployeeJobFailure(
    {
      id: "onboarding-72-onboarding-reminder",
      data: { employeeId: 17, taskType: "onboarding-reminder" },
      attemptsMade: 3,
    },
    new Error("reminder exhausted retries"),
  );

  assert.equal(recordedFailureInserts.length, 1);
  assert.equal(recordedFailureInserts[0].values[2], "onboarding-reminder");
});
