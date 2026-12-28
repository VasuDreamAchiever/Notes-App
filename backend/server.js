require("dotenv").config({ path: require("path").join(__dirname, ".env") });
const express = require("express");
const cors = require("cors");
const os = require("os");
const { connectDB, pool } = require("./config/db");
const notesRoutes = require("./routes/notes");
const employeeRoutes = require("./routes/employees");
const employeeJobRoutes = require("./routes/employeeJobs");
const { closeEmployeeQueue } = require("./config/employeeQueue");
const { closeOnboardingQueues } = require("./config/onboardingQueues");
const {
  startEmployeeQueueEvents,
  closeEmployeeQueueEvents,
} = require("./services/employeeQueueEvents");
const { connectRedis, disconnectRedis } = require("./config/redis");
const {
  startEmployeeInvalidationSubscriber,
  closeEmployeeInvalidationSubscriber,
} = require("./config/employeeLocalCache");

const app = express();
const PORT = process.env.PORT || 5000;

const instanceId = os.hostname();

// Middleware
app.use(cors());
app.use(express.json());
app.use((req, res, next) => {
  req.instanceId = instanceId;
  console.log(`[Instance: ${instanceId}] ${req.method} ${req.originalUrl}`);
  res.setHeader("X-Handled-By", instanceId);
  next();
});

// Routes
app.use("/api/notes", notesRoutes);
app.use("/api/employees", employeeRoutes);
app.use("/api/employee-jobs", employeeJobRoutes);

app.get("/api/instance", (req, res) => {
  res.json({ instanceId });
});

// Root route
app.get("/", (req, res) => {
  res.send("vasu App API is running...");
});

// Start the server only after the database is available.
let httpServer;
let redisRetryTimer;
let redisInitializationPromise;
let redisFeaturesReady = false;

async function initializeRedisFeatures() {
  await connectRedis();
  await startEmployeeInvalidationSubscriber();
  await startEmployeeQueueEvents();
  redisFeaturesReady = true;
  if (redisRetryTimer) {
    clearInterval(redisRetryTimer);
    redisRetryTimer = undefined;
  }
  console.log(`[Instance: ${instanceId}] Redis-backed features are ready.`);
}

function retryRedisInitialization() {
  if (redisFeaturesReady || redisInitializationPromise) {
    return;
  }
  redisInitializationPromise = initializeRedisFeatures()
    .catch((error) => {
      console.error(
        `[Instance: ${instanceId}] Redis-backed features unavailable; PostgreSQL APIs remain online:`,
        error,
      );
    })
    .finally(() => {
      redisInitializationPromise = undefined;
    });
}

const startServer = async () => {
  await connectDB();
  httpServer = app.listen(PORT, () => {
    console.log(`[Instance: ${instanceId}] Server running on port ${PORT}`);
  });
  redisRetryTimer = setInterval(retryRedisInitialization, 5000);
  retryRedisInitialization();
};

let shuttingDown = false;
async function shutdown(signal) {
  if (shuttingDown) {
    return;
  }
  shuttingDown = true;
  console.log(`[Instance: ${instanceId}] Received ${signal}; shutting down.`);
  clearInterval(redisRetryTimer);

  const cleanup = async (label, operation) => {
    try {
      await operation();
    } catch (error) {
      console.error(`[Instance: ${instanceId}] ${label} shutdown failed:`, error);
      process.exitCode = 1;
    }
  };
  if (httpServer) {
    await cleanup(
      "HTTP server",
      () =>
        new Promise((resolve, reject) => {
          httpServer.close((error) => (error ? reject(error) : resolve()));
        }),
    );
  }
  await cleanup("BullMQ events", closeEmployeeQueueEvents);
  await cleanup("BullMQ queue", closeEmployeeQueue);
  await cleanup("Onboarding queues", closeOnboardingQueues);
  await cleanup(
    "Employee invalidation subscriber",
    closeEmployeeInvalidationSubscriber,
  );
  await cleanup("Redis", disconnectRedis);
  await cleanup("PostgreSQL", () => pool.end());
}

process.once("SIGINT", () => shutdown("SIGINT"));
process.once("SIGTERM", () => shutdown("SIGTERM"));

startServer().catch((error) => {
  console.error("Error starting server:", error);
  process.exitCode = 1;
  shutdown("startup failure").catch((shutdownError) => {
    console.error("Error during startup cleanup:", shutdownError);
  });
});
