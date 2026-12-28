const { FlowProducer } = require("bullmq");
const { createQueueConnection } = require("../config/employeeQueueRedis");
const { createOnboardingQueue } = require("../config/onboardingQueues");
const {
  ONBOARDING_ORCHESTRATION_QUEUE,
  ONBOARDING_TASK_TYPES,
  getOnboardingQueueName,
} = require("../config/onboardingQueueConstants");

let connection;
let flowProducer;
let reminderQueueHandle;

function getFlowProducer() {
  if (!flowProducer) {
    connection = createQueueConnection("onboarding-flow-producer");
    flowProducer = new FlowProducer({ connection });
    flowProducer.on("error", (error) => {
      console.error("[Onboarding flow producer] Redis error:", error);
    });
  }
  return flowProducer;
}

function parseEvent(event) {
  const payload =
    typeof event.payload === "string" ? JSON.parse(event.payload) : event.payload;
  const employeeId = Number(payload?.employeeId);
  const workflowId = payload?.workflowId;
  const priority = payload?.priority || "normal";
  if (
    event.event_type !== "ONBOARDING_REQUESTED" ||
    event.aggregate_type !== "employee_onboarding" ||
    employeeId < 1 ||
    !Number.isSafeInteger(employeeId) ||
    employeeId !== Number(event.aggregate_id) ||
    typeof workflowId !== "string" ||
    !["critical", "normal", "bulk"].includes(priority) ||
    typeof payload?.name !== "string" ||
    typeof payload?.email !== "string" ||
    typeof payload?.managerEmail !== "string" ||
    typeof payload?.reminderDueAt !== "string" ||
    Number.isNaN(Date.parse(payload?.reminderDueAt)) ||
    typeof payload?.businessTimezone !== "string"
  ) {
    throw new Error(`Outbox event ${event.id} has an invalid onboarding payload`);
  }
  return { ...payload, employeeId, workflowId, priority };
}

function getJobOptions(jobId, priority) {
  const priorities = { critical: 1, normal: 5, bulk: 10 };
  return {
    jobId,
    attempts: 3,
    backoff: { type: "exponential", delay: 1000 },
    removeOnComplete: { count: 1000 },
    removeOnFail: { count: 5000 },
    priority: priorities[priority],
  };
}

function buildEmployeeOnboardingFlow(event) {
  const payload = parseEvent(event);
  const eventId = String(event.id);
  const parentJobId = `onboarding-${eventId}-parent`;
  const children = ONBOARDING_TASK_TYPES.map((taskType) => {
    const jobId = `onboarding-${eventId}-${taskType}`;
    return {
      name: `Onboarding: ${taskType}`,
      queueName: getOnboardingQueueName(taskType, payload.priority),
      data: {
        ...payload,
        eventId,
        taskType,
        idempotencyKey: jobId,
      },
      opts: getJobOptions(jobId, payload.priority),
    };
  });

  return {
    name: "Complete employee onboarding",
    queueName: ONBOARDING_ORCHESTRATION_QUEUE,
    data: {
      workflowId: payload.workflowId,
      eventId,
      employeeId: payload.employeeId,
      priority: payload.priority,
    },
    opts: getJobOptions(parentJobId, payload.priority),
    children,
  };
}

function buildOnboardingReminderJob(event) {
  const payload = parseEvent(event);
  const eventId = String(event.id);
  const jobId = `onboarding-${eventId}-onboarding-reminder`;
  const delayMs = Math.max(
    0,
    Date.parse(payload.reminderDueAt) - Date.now(),
  );
  return {
    name: "Send onboarding reminder",
    data: {
      ...payload,
      eventId,
      taskType: "onboarding-reminder",
      idempotencyKey: jobId,
    },
    opts: {
      ...getJobOptions(jobId, payload.priority),
      delay: delayMs,
    },
  };
}

async function ensureOnboardingReminder(event) {
  if (!reminderQueueHandle) {
    reminderQueueHandle = createOnboardingQueue(ONBOARDING_ORCHESTRATION_QUEUE);
  }
  const reminder = buildOnboardingReminderJob(event);
  return reminderQueueHandle.queue.add(reminder.name, reminder.data, reminder.opts);
}

async function enqueueEmployeeOnboardingFlow(event) {
  const flowDefinition = buildEmployeeOnboardingFlow(event);
  const flow = await getFlowProducer().add(flowDefinition);
  await ensureOnboardingReminder(event);
  console.log(
    `[Onboarding flow] Submitted workflow=${flowDefinition.data.workflowId} eventId=${flowDefinition.data.eventId} parentJobId=${flowDefinition.opts.jobId} childCount=${flowDefinition.children.length}.`,
  );
  return flow;
}

async function closeOnboardingFlowProducer() {
  if (!flowProducer && !reminderQueueHandle) {
    return;
  }
  try {
    if (flowProducer) {
      await flowProducer.close();
    }
  } finally {
    if (reminderQueueHandle) {
      await reminderQueueHandle.close();
    }
    if (connection && connection.status !== "end") {
      await connection.quit();
    }
    flowProducer = undefined;
    connection = undefined;
    reminderQueueHandle = undefined;
  }
}

module.exports = {
  buildEmployeeOnboardingFlow,
  buildOnboardingReminderJob,
  ensureOnboardingReminder,
  enqueueEmployeeOnboardingFlow,
  closeOnboardingFlowProducer,
};
