const assert = require("node:assert/strict");
const { test } = require("node:test");

const outboxEvents = new Map();
const operations = new Map();
let nextEventId = 1;

const fakeClient = {
  async query(sql, values = []) {
    if (["BEGIN", "COMMIT", "ROLLBACK"].includes(sql)) {
      return { rows: [] };
    }
    if (sql.includes("SELECT id, payload") && sql.includes("outbox_events")) {
      const event = outboxEvents.get(values[0]);
      return { rows: event ? [event] : [] };
    }
    if (sql.includes("INSERT INTO outbox_events")) {
      const [employeeId, serializedPayload, keyHash] = values;
      if (keyHash && outboxEvents.has(keyHash)) {
        return { rows: [] };
      }
      const event = {
        id: nextEventId++,
        employeeId,
        payload: JSON.parse(serializedPayload),
      };
      if (keyHash) {
        outboxEvents.set(keyHash, event);
      }
      return { rows: [{ id: event.id }] };
    }
    throw new Error(`Unexpected client SQL: ${sql}`);
  },
  release() {},
};

const fakePool = {
  connect: async () => fakeClient,
  async query(sql, values = []) {
    const jobId = String(values[0]);
    if (sql.includes("INSERT INTO employee_job_operations")) {
      let operation = operations.get(jobId);
      if (!operation) {
        operation = {
          job_id: jobId,
          employee_id: Number(values[1]),
          job_type: values[2],
          job_data: JSON.parse(values[3]),
          provider_idempotency_key: jobId,
          status: "processing",
          attempts: 1,
          locked_by: values[4],
          result: null,
        };
        operations.set(jobId, operation);
        return { rows: [operation] };
      }
      if (operation.status === "pending") {
        operation.status = "processing";
        operation.attempts += 1;
        operation.locked_by = values[4];
        return { rows: [operation] };
      }
      return { rows: [] };
    }
    if (
      sql.includes("SELECT *") &&
      sql.includes("employee_job_operations")
    ) {
      const operation = operations.get(jobId);
      return { rows: operation ? [operation] : [] };
    }
    if (sql.includes("SET status = 'completed'")) {
      const operation = operations.get(jobId);
      operation.status = "completed";
      operation.result = JSON.parse(values[2]);
      return { rowCount: 1 };
    }
    if (sql.includes("SET status = 'pending'")) {
      operations.get(jobId).status = "pending";
      return { rowCount: 1 };
    }
    if (sql.includes("SET status = 'failed'")) {
      operations.get(jobId).status = "failed";
      return { rowCount: 1 };
    }
    throw new Error(`Unexpected pool SQL: ${sql}`);
  },
};

const dbPath = require.resolve("../config/db");
require.cache[dbPath] = {
  id: dbPath,
  filename: dbPath,
  loaded: true,
  exports: { pool: fakePool },
};

const {
  submitEmployeeJobRequest,
} = require("../services/employeeJobRequestSubmission");
const {
  processEmployeeJob,
} = require("../services/employeeJobProcessors");

test("the same idempotency key and payload reuse one outbox event", async () => {
  const jobs = [
    {
      type: "welcome-email",
      employee: { id: 8, name: "Test Employee", email: "test@example.com" },
    },
  ];

  const first = await submitEmployeeJobRequest(jobs, "request-retry-key");
  const replay = await submitEmployeeJobRequest(jobs, "request-retry-key");
  assert.equal(replay.eventId, first.eventId);
  assert.equal(replay.duplicateRequest, true);

  await assert.rejects(
    submitEmployeeJobRequest(
      [{ ...jobs[0], type: "employee-pdf" }],
      "request-retry-key",
    ),
    (error) => error.statusCode === 409,
  );
});

test("a completed operation returns its stored result on duplicate execution", async () => {
  process.env.WELCOME_EMAIL_DELAY_MS = "0";
  process.env.EMPLOYEE_JOB_TIMEOUT_MS = "1000";
  const job = {
    id: "stable-provider-key",
    data: {
      type: "welcome-email",
      employeeId: 7,
      email: "employee@example.com",
    },
    opts: { attempts: 3 },
    attemptsMade: 0,
  };

  const firstResult = await processEmployeeJob(job);
  const duplicateResult = await processEmployeeJob(job);
  assert.equal(operations.get(job.id).status, "completed");
  assert.equal(operations.get(job.id).attempts, 1);
  assert.deepEqual(duplicateResult, firstResult);
});

test("a timed-out provider attempt releases its claim for BullMQ retry", async () => {
  process.env.PDF_GENERATION_DELAY_MS = "100";
  process.env.EMPLOYEE_JOB_TIMEOUT_MS = "5";
  const job = {
    id: "timeout-retry-key",
    data: { type: "employee-pdf", employeeId: 9, name: "Retry Employee" },
    opts: { attempts: 3 },
    attemptsMade: 0,
  };

  await assert.rejects(processEmployeeJob(job), /timed out/);
  assert.equal(operations.get(job.id).status, "pending");

  process.env.PDF_GENERATION_DELAY_MS = "0";
  process.env.EMPLOYEE_JOB_TIMEOUT_MS = "1000";
  job.attemptsMade = 1;
  const result = await processEmployeeJob(job);
  assert.equal(operations.get(job.id).status, "completed");
  assert.equal(result.employeeId, 9);
});
