const { Queue } = require("bullmq");
const { createQueueConnection } = require("./employeeQueueRedis");
const { EMPLOYEE_QUEUE_NAME } = require("./employeeQueueConstants");

const queueConnection = createQueueConnection("employee-queue");
const employeeQueue = new Queue(EMPLOYEE_QUEUE_NAME, {
  connection: queueConnection,
  defaultJobOptions: {
    attempts: 3,
    backoff: { type: "exponential", delay: 1000 },
    removeOnComplete: { count: 1000 },
    removeOnFail: { count: 5000 },
  },
});

employeeQueue.on("error", (error) => {
  console.error("[Employee queue] Redis error:", error);
});

async function closeEmployeeQueue() {
  try {
    await employeeQueue.close();
  } finally {
    if (queueConnection.status !== "end") {
      await queueConnection.quit();
    }
  }
}

module.exports = {
  employeeQueue,
  closeEmployeeQueue,
};
