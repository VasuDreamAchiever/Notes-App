require("dotenv").config({
  path: require("path").join(__dirname, "..", ".env"),
});

const os = require("node:os");
const { randomUUID } = require("node:crypto");
const { pool } = require("../config/db");
const {
  connectRedis,
  disconnectRedis,
  advanceEmployeeCacheVersionStrict,
  invalidateEmployeeRedisKeys,
  publishEmployeeInvalidationStrict,
} = require("../config/redis");

const workerId = `${os.hostname()}:${process.pid}:${randomUUID()}`;
const BATCH_SIZE = 10;
const POLL_INTERVAL_MS = 1000;
const MAX_ATTEMPTS = 10;
let stopRequested = false;

const sleep = (milliseconds) =>
  new Promise((resolve) => setTimeout(resolve, milliseconds));

async function claimPendingEvents() {
  const client = await pool.connect();
  let transactionStarted = false;

  try {
    await client.query("BEGIN");
    transactionStarted = true;
    const { rows } = await client.query(
      `WITH claimed AS (
         SELECT id
         FROM outbox_events
         WHERE (
           status = 'pending'
           AND next_attempt_at <= NOW()
         )
         OR (
           status = 'processing'
           AND locked_until < NOW()
         )
         ORDER BY id
         LIMIT $2
         FOR UPDATE SKIP LOCKED
       )
       UPDATE outbox_events AS o
       SET status = 'processing',
           attempts = attempts + 1,
           locked_by = $1,
           locked_until = NOW() + INTERVAL '30 seconds'
       FROM claimed
       WHERE o.id = claimed.id
       RETURNING o.*`,
      [workerId, BATCH_SIZE],
    );

    await client.query("COMMIT");
    transactionStarted = false;
    return rows;
  } catch (error) {
    if (transactionStarted) {
      try {
        await client.query("ROLLBACK");
      } catch (rollbackError) {
        console.error("[Outbox worker] Claim rollback failed:", rollbackError);
      }
    }
    throw error;
  } finally {
    client.release();
  }
}

function getEmployeeEventPayload(event) {
  const payload =
    typeof event.payload === "string"
      ? JSON.parse(event.payload)
      : event.payload;
  const employeeId = Number(payload?.employeeId);
  const version = Number(payload?.version);

  if (
    event.aggregate_type !== "employee" ||
    !Number.isSafeInteger(employeeId) ||
    employeeId < 1 ||
    employeeId !== Number(event.aggregate_id) ||
    !Number.isSafeInteger(version) ||
    version < 1 ||
    !["EMPLOYEE_CREATED", "EMPLOYEE_UPDATED", "EMPLOYEE_DELETED"].includes(
      event.event_type,
    )
  ) {
    throw new Error(`Outbox event ${event.id} has an invalid employee payload`);
  }

  return { ...payload, employeeId, version };
}

async function processEvent(event) {
  const payload = getEmployeeEventPayload(event);
  console.log(
    `[Outbox worker ${workerId}] Processing event ${event.id} (${event.event_type}) for employee ${payload.employeeId} version ${payload.version}.`,
  );

  await advanceEmployeeCacheVersionStrict(
    payload.employeeId,
    payload.version,
    console.log,
  );
  await invalidateEmployeeRedisKeys(
    [payload.employeeId],
    [payload.previousDepartment, payload.department],
    console.log,
  );
  await publishEmployeeInvalidationStrict(
    {
      type: event.event_type,
      employeeId: payload.employeeId,
      version: payload.version,
    },
    console.log,
  );
}

async function markEventProcessed(event) {
  const { rowCount } = await pool.query(
    `UPDATE outbox_events
     SET status = 'processed',
         processed_at = NOW(),
         locked_by = NULL,
         locked_until = NULL,
         last_error = NULL
     WHERE id = $1
       AND locked_by = $2
       AND status = 'processing'`,
    [event.id, workerId],
  );

  if (rowCount !== 1) {
    throw new Error(`Worker no longer owns outbox event ${event.id}`);
  }
}

async function scheduleRetry(event, error) {
  const delayMs = Math.min(1000 * 2 ** (event.attempts - 1), 60_000);
  const { rowCount } = await pool.query(
    `UPDATE outbox_events
     SET status = CASE
           WHEN attempts >= $3 THEN 'failed'
           ELSE 'pending'
         END,
         next_attempt_at = NOW() + ($4::double precision * INTERVAL '1 millisecond'),
         locked_by = NULL,
         locked_until = NULL,
         last_error = $5
     WHERE id = $1
       AND locked_by = $2
       AND status = 'processing'`,
    [event.id, workerId, MAX_ATTEMPTS, delayMs, String(error.message || error)],
  );

  if (rowCount !== 1) {
    throw new Error(`Worker no longer owns outbox event ${event.id}`);
  }

  const status = event.attempts >= MAX_ATTEMPTS ? "failed" : "pending";
  console.error(
    `[Outbox worker ${workerId}] Event ${event.id} ${status}; retry delay ${delayMs}ms; error: ${error.message || error}`,
  );
}

async function processClaimedEvent(event) {
  try {
    await processEvent(event);
    await markEventProcessed(event);
    console.log(`[Outbox worker ${workerId}] Event ${event.id} processed.`);
  } catch (error) {
    console.error(
      `[Outbox worker ${workerId}] Event ${event.id} processing failed:`,
      error,
    );
    try {
      await scheduleRetry(event, error);
    } catch (retryError) {
      console.error(
        `[Outbox worker ${workerId}] Could not schedule retry for event ${event.id}:`,
        retryError,
      );
    }
  }
}

async function runWorker() {
  console.log(`[Outbox worker ${workerId}] Starting.`);
  await connectRedis();

  while (!stopRequested) {
    let events;
    try {
      events = await claimPendingEvents();
    } catch (error) {
      console.error(`[Outbox worker ${workerId}] Claim failed:`, error);
      await sleep(POLL_INTERVAL_MS);
      continue;
    }

    if (events.length === 0) {
      await sleep(POLL_INTERVAL_MS);
      continue;
    }

    await Promise.all(events.map(processClaimedEvent));
  }
}

process.on("SIGINT", () => {
  stopRequested = true;
});
process.on("SIGTERM", () => {
  stopRequested = true;
});

runWorker()
  .catch((error) => {
    console.error(`[Outbox worker ${workerId}] Fatal error:`, error);
    process.exitCode = 1;
  })
  .finally(async () => {
    try {
      await disconnectRedis();
    } catch (error) {
      console.error(
        `[Outbox worker ${workerId}] Redis shutdown failed:`,
        error,
      );
    }
    try {
      await pool.end();
    } catch (error) {
      console.error(
        `[Outbox worker ${workerId}] PostgreSQL shutdown failed:`,
        error,
      );
    }
    console.log(`[Outbox worker ${workerId}] Stopped.`);
  });
