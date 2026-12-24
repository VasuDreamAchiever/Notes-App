const { QueueEvents } = require("bullmq");
const { EMPLOYEE_QUEUE_NAME } = require("../config/employeeQueueConstants");
const { createQueueConnection } = require("../config/employeeQueueRedis");

const queueEventsConnection = createQueueConnection("employee-queue-events");
const queueEvents = new QueueEvents(EMPLOYEE_QUEUE_NAME, {
  connection: queueEventsConnection,
});

queueEvents.on("waiting", ({ jobId }) => {
  console.log(`[Employee queue events] Job ${jobId} is waiting.`);
});
queueEvents.on("active", ({ jobId }) => {
  console.log(`[Employee queue events] Job ${jobId} is active.`);
});
queueEvents.on("completed", ({ jobId }) => {
  console.log(`[Employee queue events] Job ${jobId} completed.`);
});
queueEvents.on("failed", ({ jobId, failedReason }) => {
  console.error(
    `[Employee queue events] Job ${jobId} failed: ${failedReason}`,
  );
});
queueEvents.on("error", (error) => {
  console.error("[Employee queue events] Redis error:", error);
});

async function startEmployeeQueueEvents() {
  await queueEvents.waitUntilReady();
}

async function closeEmployeeQueueEvents() {
  try {
    await queueEvents.close();
  } finally {
    if (queueEventsConnection.status !== "end") {
      await queueEventsConnection.quit();
    }
  }
}

module.exports = {
  startEmployeeQueueEvents,
  closeEmployeeQueueEvents,
};
