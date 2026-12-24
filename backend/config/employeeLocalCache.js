const { LRUCache } = require("lru-cache");
const { createClient } = require("redis");
const { publishEmployeeInvalidationStrict } = require("./redis");

const CHANNEL = "employee:invalidation";
const employeeCache = new LRUCache({
  max: 10,
  ttl: 30_000,
});

const subscriber = createClient({
  url: process.env.REDIS_URL || "redis://127.0.0.1:6379",
});

let subscriberStarted = false;
let reconnectPending = false;
let subscriptionPromise;
let cacheGeneration = 0;

subscriber.on("error", (error) => {
  console.error("[Employee subscriber] Redis error:", error);
});

function getLocalEmployee(id) {
  return employeeCache.get(String(id));
}

function setLocalEmployee(employee) {
  employeeCache.set(String(employee.id), employee);
}

function getLocalCacheGeneration() {
  return cacheGeneration;
}

function setLocalEmployeeIfGeneration(employee, expectedGeneration) {
  if (cacheGeneration !== expectedGeneration) {
    return false;
  }

  setLocalEmployee(employee);
  return true;
}

function deleteLocalEmployee(id) {
  cacheGeneration += 1;
  employeeCache.delete(String(id));
}

function clearLocalEmployeeCache() {
  cacheGeneration += 1;
  employeeCache.clear();
}

function handleInvalidation(message) {
  try {
    const event = JSON.parse(message);
    if (
      !["EMPLOYEE_CREATED", "EMPLOYEE_UPDATED", "EMPLOYEE_DELETED"].includes(
        event.type,
      ) ||
      !Number.isSafeInteger(event.employeeId) ||
      event.employeeId < 1
    ) {
      console.error(
        "[Employee subscriber] Ignored invalidation event:",
        message,
      );
      return;
    }

    deleteLocalEmployee(event.employeeId);
    console.log(
      `[Employee subscriber] ${event.type}: cleared local employee ${event.employeeId} (version ${event.version ?? "n/a"}).`,
    );
  } catch (error) {
    console.error("[Employee subscriber] Invalid event:", error);
  }
}

async function subscribeToInvalidations() {
  if (subscriptionPromise) {
    return subscriptionPromise;
  }

  const recovering = reconnectPending;
  subscriptionPromise = subscriber
    .subscribe(CHANNEL, handleInvalidation)
    .then(() => {
      if (recovering) {
        clearLocalEmployeeCache();
        console.log(
          "[Employee subscriber] Reconnected and subscribed; cleared local employee cache.",
        );
      } else {
        console.log(`[Employee subscriber] Subscribed to ${CHANNEL}.`);
      }
      reconnectPending = false;
    })
    .finally(() => {
      subscriptionPromise = undefined;
    });

  return subscriptionPromise;
}

subscriber.on("reconnecting", () => {
  reconnectPending = true;
  console.warn(
    "[Employee subscriber] Redis connection lost; local employee cache may be stale until reconnection.",
  );
});

subscriber.on("ready", () => {
  if (subscriberStarted && reconnectPending) {
    setTimeout(() => {
      subscribeToInvalidations().catch((error) => {
        console.error("[Employee subscriber] Resubscribe failed:", error);
      });
    }, 0);
  }
});

async function startEmployeeInvalidationSubscriber() {
  if (subscriberStarted) {
    return;
  }

  console.log("[Employee subscriber] Connecting to Redis...");
  await subscriber.connect();
  await subscribeToInvalidations();
  subscriberStarted = true;
}

async function closeEmployeeInvalidationSubscriber() {
  if (subscriber.isOpen) {
    await subscriber.quit();
  }
  subscriberStarted = false;
}

async function publishEmployeeInvalidation(event, log = console.log) {
  try {
    await publishEmployeeInvalidationStrict(event, log);
  } catch (error) {
    log(`[Redis Pub/Sub] Publish failed: ${error.message}`);
  }
}

module.exports = {
  getLocalEmployee,
  setLocalEmployee,
  getLocalCacheGeneration,
  setLocalEmployeeIfGeneration,
  deleteLocalEmployee,
  clearLocalEmployeeCache,
  startEmployeeInvalidationSubscriber,
  closeEmployeeInvalidationSubscriber,
  publishEmployeeInvalidation,
};
