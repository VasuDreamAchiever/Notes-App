const { Queue } = require("bullmq");
const { createQueueConnection } = require("./employeeQueueRedis");
const {
  ONBOARDING_ORCHESTRATION_QUEUE,
  ONBOARDING_TASK_TYPES,
  getOnboardingQueueName,
} = require("./onboardingQueueConstants");

const DEFAULT_JOB_OPTIONS = {
  attempts: 3,
  backoff: { type: "exponential", delay: 1000 },
  removeOnComplete: { count: 1000 },
  removeOnFail: { count: 5000 },
};

function createOnboardingQueue(queueName) {
  const connection = createQueueConnection(`queue-${queueName}`);
  const queue = new Queue(queueName, {
    connection,
    defaultJobOptions: DEFAULT_JOB_OPTIONS,
  });
  queue.on("error", (error) => {
    console.error(`[BullMQ ${queueName}] Redis error:`, error);
  });

  return {
    queue,
    async close() {
      try {
        await queue.close();
      } finally {
        if (connection.status !== "end") {
          await connection.quit();
        }
      }
    },
  };
}

function getAllOnboardingQueueNames() {
  return [
    ONBOARDING_ORCHESTRATION_QUEUE,
    ...ONBOARDING_TASK_TYPES.flatMap((taskType) => [
      getOnboardingQueueName(taskType, "critical"),
      getOnboardingQueueName(taskType, "normal"),
    ]),
  ];
}

const queueHandles = new Map();

function getOnboardingQueue(queueName) {
  let handle = queueHandles.get(queueName);
  if (!handle) {
    handle = createOnboardingQueue(queueName);
    queueHandles.set(queueName, handle);
  }
  return handle.queue;
}

async function closeOnboardingQueues() {
  const handles = [...queueHandles.values()];
  queueHandles.clear();
  const results = await Promise.allSettled(
    handles.map((handle) => handle.close()),
  );
  const errors = results
    .filter((result) => result.status === "rejected")
    .map((result) => result.reason);
  if (errors.length > 0) {
    throw new AggregateError(errors, "One or more onboarding queues failed to close");
  }
}

module.exports = {
  DEFAULT_JOB_OPTIONS,
  createOnboardingQueue,
  getAllOnboardingQueueNames,
  getOnboardingQueue,
  closeOnboardingQueues,
};
