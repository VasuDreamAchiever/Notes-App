# BullMQ workflow: code-level learning guide

This guide follows the implementation in this repository. It explains who calls
which function, which data is passed, what the database checks, and what the
different IDs and locks mean.

> **Scope:** PDF generation and email delivery are simulations. The provider
> adapters do not call an email vendor, create a PDF, or perform a real external
> side effect.

## 1. The main pieces

There are three backend processes with different responsibilities:

| Process | Main responsibility | Code |
|---|---|---|
| API | Validate HTTP requests; write employee or job-request records to PostgreSQL; return promptly | [server.js](./backend/server.js), [controllers/](./backend/controllers) |
| Outbox publisher | Read committed PostgreSQL outbox events; preserve the existing cache invalidation flow; add BullMQ jobs to Redis | [outboxWorker.js](./backend/workers/outboxWorker.js) |
| BullMQ worker | Claim a job, run the simulated provider adapter, and persist the result/failure | [employeeJobsWorker.js](./backend/workers/employeeJobsWorker.js), [employeeJobProcessors.js](./backend/services/employeeJobProcessors.js) |

PostgreSQL is the durable record of what the application accepted. Redis/BullMQ
is the job transport and execution queue. The outbox connects the two so an
accepted request is not lost just because Redis is temporarily unavailable.

```mermaid
flowchart LR
    FE[Frontend] -->|HTTP| API[Express API]
    API -->|transaction: employee + outbox event| PG[(PostgreSQL)]
    API -->|transaction: job-request outbox event| PG
    OW[Outbox worker] -->|claim, lease, retry| PG
    OW -->|enqueue stable job IDs| R[(Redis / BullMQ)]
    JW[BullMQ worker] -->|consume job| R
    JW -->|claim operation, save result/failure| PG
    JW --> PA[Mock provider adapter]
    API -->|monitoring endpoints| R
    API -->|durable status and failures| PG
```

The outbox worker is **not** the email/PDF worker:

- The outbox worker delivers committed application events to BullMQ and keeps
  the existing Redis cache invalidation work working.
- The BullMQ worker performs the background job itself.

Both need to run for employee creation to flow automatically from PostgreSQL
to the simulated email/PDF work.

## 2. Important IDs and keys: don't mix them up

Several different values are called an ID or key. Each protects a different
boundary.

| Value | Created by | Used for | Stable across |
|---|---|---|---|
| HTTP `Idempotency-Key` | API caller | Recognize a retry of the same direct job-submission request | HTTP retries with the same key |
| `idempotency_key_hash` | API service, SHA-256 of the HTTP key | PostgreSQL lookup/unique constraint; raw key is not stored | Same supplied HTTP key |
| `requestHash` | API service, SHA-256 of normalized request fields | Detect reuse of one HTTP key for a *different* payload | Equivalent request payloads |
| Outbox event `id` | PostgreSQL identity column | Identify one durable event | Publisher retries |
| BullMQ `jobId` | Producer, derived from outbox event ID | Deduplicate queue submission; identify one job | Outbox retries and job attempts |
| `provider_idempotency_key` | Operation ledger, set to the BullMQ job ID | Passed to a real provider adapter to deduplicate external effects | Provider retries for that job |
| Operation `claimToken` | Operation service, fresh UUID | Prove which worker attempt currently owns the database operation row | One database claim attempt only |
| Outbox `locked_by` | Outbox worker ID | Show which publisher currently owns an outbox event | One publisher process identity/lease |

**The HTTP idempotency key is not checked by the BullMQ worker.** The API
checks it when accepting a direct job request. The outbox publisher and
BullMQ worker use the event-derived job ID instead.

## 3. Flow A: create an employee from the frontend

### 3.1 Frontend call

In [frontend/src/pages/Employees/index.jsx](./frontend/src/pages/Employees/index.jsx),
`handleSubmit(event)` handles the form:

```js
if (editingId === null) {
  await axios.post("/api/employees", form);
  setNotice("Employee created.");
}
```

The frontend waits for the **API's employee-create response**, not for the
background jobs. A successful response means PostgreSQL committed the employee
and its outbox event.

### 3.2 Route and controller

[backend/routes/employees.js](./backend/routes/employees.js) registers
`POST /api/employees` and calls `employeeController.createEmployee`.

`createEmployee(req, res)` in
[backend/controllers/employees.js](./backend/controllers/employees.js):

1. Calls `validateEmployeeInput(req.body)`.
2. Gets a PostgreSQL client from `pool.connect()`.
3. Starts a transaction with `BEGIN`.
4. Inserts the employee and gets the created row back.
5. Calls `enqueueEmployeeOutboxEvent(client, "EMPLOYEE_CREATED", employee)`.
6. Commits both inserts with `COMMIT`.
7. Returns HTTP 201 with the employee.

The helper name `enqueueEmployeeOutboxEvent` can be confusing: it does **not**
call BullMQ. It inserts a PostgreSQL row in `outbox_events`. The name means
"record the event that will later be published."

For create, the event payload contains roughly:

```json
{
  "employeeId": 17,
  "version": 1,
  "previousDepartment": null,
  "department": "Engineering",
  "name": "Avery Example",
  "email": "avery@example.com"
}
```

The employee row and event row are in the same transaction:

```text
BEGIN
  INSERT employees ...
  INSERT outbox_events ...
COMMIT
```

If either insert fails before commit, the catch block attempts `ROLLBACK`.
Therefore the database cannot commit the employee but forget its create event.
If the HTTP response is lost *after* commit, resubmitting the same employee
email gets a uniqueness conflict (HTTP 409) rather than creating a second
employee and second create event. The create endpoint does not currently replay
the original HTTP 201 response via an `Idempotency-Key`.

### 3.3 Outbox publisher calls

`outboxWorker.js` starts `runWorker()` as its process entry point. The loop:

1. Calls `connectRedis()`. If the initial connection fails, it logs and retries.
2. Calls `claimPendingEvents()`.
3. Calls `processClaimedEvent(event)` for each claimed event.
4. Sleeps briefly if there was no work, then polls again.

`claimPendingEvents()` runs a short PostgreSQL transaction. Its query selects
events that are either pending and due, or processing with an expired lease:

```sql
WHERE (status = 'pending' AND next_attempt_at <= NOW())
   OR (status = 'processing' AND locked_until < NOW())
...
FOR UPDATE SKIP LOCKED
```

`FOR UPDATE SKIP LOCKED` is PostgreSQL's coordination point for multiple
publisher processes. If publisher A has locked an event, publisher B skips that
row instead of waiting on it. The query updates selected rows to `processing`,
increments `attempts`, sets `locked_by` to this publisher's ID, and sets a
30-second `locked_until`.

The claim transaction commits **before** Redis calls happen. The publisher does
not hold a database transaction open while talking to Redis.

`processClaimedEvent(event)` starts a lease heartbeat. Every 10 seconds it
extends `locked_until` while this publisher still owns the event. Then it calls
`processEvent(event)`.

For `EMPLOYEE_CREATED`, `processEvent`:

1. Parses and validates the employee event payload.
2. Advances the existing employee cache-version fence.
3. Invalidates existing Redis employee cache keys.
4. Publishes the existing local-cache invalidation event.
5. Calls `enqueueEmployeeCreatedJobs({ id: event.id, payload: employee })`.

`enqueueEmployeeCreatedJobs` calls `enqueueEmployeeJobs`, which uses
BullMQ's `queue.addBulk()` to add two jobs. For outbox event 57, their IDs are:

```text
outbox-57-pdf
outbox-57-welcome
```

After Redis accepts them, the publisher calls `markEventProcessed(event)`.
That SQL update includes both the event ID and `locked_by = thisWorkerId`; a
publisher that lost its lease cannot acknowledge somebody else's event.

If any step fails, `scheduleRetry(event, error)` returns the row to `pending`
with exponential delay. After ten publisher attempts it records the event as
`failed`. A failed outbox event can be manually returned to `pending` with the
`outbox:retry` command described below.

## 4. Flow B: submit a job through the job API

The job API is different from employee creation. Routes are mounted in
[backend/server.js](./backend/server.js) under `/api/employee-jobs`; the
individual/bulk routes are in
[backend/routes/employeeJobs.js](./backend/routes/employeeJobs.js).

### 4.1 Individual job call chain

For `POST /api/employee-jobs/jobs`, the call chain is:

```text
Express route
  -> submitJob(req, res)
     -> isValidJobRequest(req.body)
     -> loadEmployees([job])
     -> submitEmployeeJobRequest(jobs, Idempotency-Key header)
     -> getSubmittedJobIds(eventId, jobs)
  -> HTTP 202 response
```

`isValidJobRequest` checks that:

- the body has an integer `employeeId > 0`;
- `type` is one of `employee-pdf` or `welcome-email`.

`loadEmployees` selects the requested employee rows from PostgreSQL. A missing
employee returns 404; the controller does not put a job for an unknown employee
in the outbox.

The controller calls `submitEmployeeJobRequest` with an array containing the
job type and employee row. It does **not** call BullMQ directly. The request
service writes a `EMPLOYEE_JOB_SUBMITTED` event in PostgreSQL and returns its
event ID. The API responds 202 with a deterministic job ID such as
`outbox-82-0`. `state: "accepted"` means "the outbox event committed," not
"BullMQ already reports waiting."

### 4.2 What gets hashed, exactly?

The service normalizes the request. The normalized job contains the values
needed later by the worker:

```json
{
  "employeeId": 17,
  "type": "welcome-email",
  "name": "Avery Example",
  "email": "avery@example.com"
}
```

It computes **two different SHA-256 hashes**:

```js
const idempotencyKeyHash = hash(idempotencyKey);
const requestHash = hash(
  JSON.stringify(
    normalizedJobs.map(({ employeeId, type }) => ({ employeeId, type })),
  ),
);
```

- `idempotencyKeyHash` answers: **"Have we accepted this caller's key before?"**
- `requestHash` answers: **"Was that key previously used for this same
  employee/job-type request?"**

The request fingerprint deliberately contains only `employeeId` and `type`.
Employee name/email are a snapshot for the job payload, not the identity of the
request. So a retry can still match if an employee's name or email was edited
after the original request.

The raw HTTP key is not stored in PostgreSQL. SHA-256 is deterministic: the
same input produces the same digest, so the digest can be looked up later.
Hashing is not encryption and is not used to hide a password; the key is an
opaque retry token.

The outbox payload is conceptually:

```json
{
  "requestHash": "<sha256 of normalized employeeId/type list>",
  "jobs": [
    {
      "employeeId": 17,
      "type": "welcome-email",
      "name": "Avery Example",
      "email": "avery@example.com"
    }
  ]
}
```

The row also has `idempotency_key_hash`, a separate database column.

### 4.3 When and where is the key checked?

This is checked **inside `submitEmployeeJobRequest` at API request time**, not
by the publisher and not by a BullMQ worker.

The order is:

1. If there is a key, calculate `idempotencyKeyHash`.
2. Query `outbox_events` for that hash.
3. If found, compare the stored `payload.requestHash` with the new
   `requestHash`.
   - Same fingerprint: commit the read transaction and return the existing
     event ID/jobs. `duplicateRequest` is `true`.
   - Different fingerprint: return HTTP 409. The same key cannot mean two
     different requests.
4. If not found, insert a new outbox event with that hash.
5. The unique partial index on `outbox_events.idempotency_key_hash` is the
   final arbiter if another API instance inserts the same key concurrently.

The race between two API instances looks like this:

```mermaid
sequenceDiagram
    participant A as API instance A
    participant B as API instance B
    participant DB as PostgreSQL unique index
    A->>DB: SELECT hash: not found
    B->>DB: SELECT hash: not found
    A->>DB: INSERT same hash
    DB-->>A: inserted event 82
    B->>DB: INSERT same hash ON CONFLICT DO NOTHING
    DB-->>B: no row inserted
    B->>DB: SELECT hash again
    DB-->>B: existing event 82 and requestHash
    Note over A,B: Both return job ID outbox-82-0
```

The initial `SELECT` is useful for the common retry case. It is **not sufficient
for concurrency by itself**: both API instances can select "not found" at the
same time. The database unique index plus `INSERT ... ON CONFLICT DO NOTHING`
closes that race. The code then selects the winner's row and performs the same
fingerprint comparison.

The partial unique index applies only when `idempotency_key_hash IS NOT NULL`.
Without an `Idempotency-Key` header, the service stores `NULL`; every submission
is a new request and can produce new jobs. Supply a key when retrying a request
whose HTTP response might have been lost.

### 4.4 Bulk request behavior

`submitBulkJobs` checks that `jobs` is an array containing 1–100 valid items.
It loads the referenced employees, then passes the full ordered list to
`submitEmployeeJobRequest`. One outbox event represents that batch. The
publisher later creates stable IDs by batch index:

```text
outbox-83-0
outbox-83-1
...
outbox-83-99
```

The order is part of the fingerprint. Retrying the same key with the same
ordered batch returns the same event/jobs; changing the order or job types
counts as a different request and returns 409.

## 5. From outbox event to BullMQ job payload

The outbox publisher has two event paths in `processEvent`:

1. `EMPLOYEE_CREATED`: perform the existing cache work, then create PDF and
   welcome-email jobs with suffixes `-pdf` and `-welcome`.
2. `EMPLOYEE_JOB_SUBMITTED`: call `enqueueSubmittedEmployeeJobs(event)` and
   create one job per item with a numeric suffix.

Both paths eventually call `enqueueEmployeeJobs`, which maps each item through
`createJob` and calls BullMQ `employeeQueue.addBulk(...)`.

An example BullMQ job is:

```js
{
  name: "Send welcome email",
  data: {
    type: "welcome-email",
    employeeId: 17,
    name: "Avery Example",
    email: "avery@example.com"
  },
  opts: {
    jobId: "outbox-82-0"
  }
}
```

For employee-created jobs, IDs are stable from the outbox event. For direct
requests, IDs are stable from the event ID and batch index. BullMQ uses `jobId`
to avoid adding another queue job with that ID while the existing one remains
in Redis.

BullMQ defaults in [config/employeeQueue.js](./backend/config/employeeQueue.js):

- `attempts: 3`: maximum processor attempts for ordinary errors;
- exponential backoff starting at 1,000 ms;
- retain the newest 1,000 completed and 5,000 failed jobs in Redis.

The outbox and BullMQ are both at-least-once systems: they may try work again
after a crash. Stable IDs and the PostgreSQL operation ledger make those
retries safe for the same logical job. BullMQ's Redis retention alone is not a
permanent idempotency store because old jobs are removed.

## 6. BullMQ worker: exact processor call chain

The separate worker entry point is
[backend/workers/employeeJobsWorker.js](./backend/workers/employeeJobsWorker.js).
Compose starts it as its own Node process and gives it Redis and PostgreSQL
configuration.

At startup it:

1. Validates concurrency, timeout, lock duration, and stalled-job settings.
2. Constructs `new Worker(EMPLOYEE_QUEUE_NAME, processEmployeeJob, options)`.
3. Connects to PostgreSQL with `connectDB()`.
4. Waits for BullMQ with `worker.waitUntilReady()`.
5. Reconciles retained failed BullMQ jobs to PostgreSQL, then repeats that
   reconciliation periodically.

Each time BullMQ gives it a job, it calls `processEmployeeJob(job)`.

### 6.1 Validate the payload

`validateEmployeeJob(job)` checks the job payload:

- positive integer employee ID;
- known `type`;
- welcome-email jobs have a nonempty email;
- PDF jobs have a string name.

Invalid payloads are thrown as BullMQ `UnrecoverableError`. Retrying an
unchanged invalid payload would not help.

### 6.2 Atomically claim the durable operation

`startEmployeeJobOperation(job)` creates a fresh `claimToken` UUID, then
attempts an `INSERT ... ON CONFLICT (job_id) DO UPDATE ... RETURNING` against
`employee_job_operations`.

The table's `job_id` is the primary key. The update only takes ownership if:

```sql
status = 'pending'
OR (status = 'processing' AND locked_until < NOW())
```

The database operation is therefore an atomic "claim if pending or lease
expired" check. `locked_by` stores this particular attempt's claim token;
`locked_until` is a lease that allows recovery if the process dies.

Outcomes:

- A row is returned: this attempt owns it and may call the provider adapter.
- No row is returned, then a `SELECT` sees `completed`: reuse the stored result;
  **do not call the adapter again**.
- The row is still `processing` under another unexpired lease: wait 250 ms and
  check again.
- The row is `failed`: stop with `UnrecoverableError`; an operator must use the
  manual retry command to reset it.

On completion, `completeEmployeeJobOperation` updates the row only if both
`job_id` and `locked_by = claimToken` still match. If this attempt lost its
lease, it cannot overwrite the new owner's result.

The claim token is intentionally different from the provider idempotency key:

```text
job ID / provider idempotency key: stable, e.g. outbox-82-0
claim token: fresh UUID for this attempt, e.g. 3e...a9
```

### 6.3 Call the provider adapter with timeout and stable key

`processEmployeeJob` selects the adapter by type:

```js
const providerArguments = {
  ...employee,
  idempotencyKey: operation.provider_idempotency_key,
  signal: controller.signal,
};

const providerCall =
  employee.type === EMPLOYEE_JOB_TYPES.PDF
    ? generateEmployeePdf(providerArguments)
    : sendWelcomeEmail(providerArguments);
```

The provider idempotency key comes from the database operation row and is
currently the stable BullMQ job ID. It does **not** change on retries.

The processor races the provider call against
`EMPLOYEE_JOB_TIMEOUT_MS` (default 20 seconds). When time expires, it aborts
the signal and treats the attempt as a retryable error. The mock provider's
delay listens to this signal and stops waiting.

The mock adapter returns a synthetic result and a deterministic mock provider
request ID derived from the key. It does not make an external request and does
not itself deduplicate external side effects. A real provider adapter must pass
the same key to the provider's idempotency facility, if one exists.

### 6.4 How success, transient errors, and permanent errors are stored

On success:

```text
provider adapter returns result
  -> completeEmployeeJobOperation(jobId, claimToken, result)
  -> DB status = completed, result JSON stored
  -> processor returns result to BullMQ
  -> BullMQ records completed state in Redis
```

The order matters. If the provider succeeds but the worker crashes before the
PostgreSQL completion update, the database row remains `processing` until its
lease expires. A retry can call the provider again with the **same**
idempotency key. Only a real provider that honors that key can prevent a
duplicate external effect in this exact failure window.

On an ordinary/transient error:

- while attempts remain: `releaseEmployeeJobOperation` sets status back to
  `pending`, stores the error, and releases the claim; the error is rethrown so
  BullMQ applies its exponential backoff;
- on the final attempt: `failEmployeeJobOperation` records `failed` and the
  error before the error is rethrown.

For a permanent provider rejection, the adapter should throw
`EmployeeJobProviderError` with `{ permanent: true }`. The processor records
`failed` and throws BullMQ's `UnrecoverableError`, which skips the remaining
automatic retries.

The `employee_job_operations` table is created by
[migration 005](./backend/migrations/005_employee_job_reliability.sql). It
stores job ID/type/data, stable provider key, operation state, attempt count,
lease owner/expiry, result, and last error.

## 7. What “idempotent” guarantees here—and what it doesn't

There are multiple duplicate windows, and each has a different guard:

| Duplicate window | Guard in this project | Limit |
|---|---|---|
| HTTP caller retries direct job request | `Idempotency-Key` hash + request fingerprint in PostgreSQL | Only if caller supplies and reuses the same key |
| Two API instances accept same key at once | Unique partial PostgreSQL index + `ON CONFLICT DO NOTHING` | Same key with different payload gets 409 |
| Outbox publisher retries after BullMQ add | Stable `jobId` derived from outbox event ID | BullMQ only deduplicates while that job remains in Redis |
| BullMQ invokes same job again after crash/retry | `employee_job_operations.job_id` primary key; completed result is reused | Applies to the same job ID, not arbitrary different job IDs for same employee/type |
| Provider accepted request, worker crashed before DB completion | Same `provider_idempotency_key` is sent again | Real provider must support/honor the key; mock provider cannot prove this |

So this is not a universal "only once" switch. It is a chain of specific
deduplication boundaries. If you send the same job twice without an
`Idempotency-Key`, the API intentionally creates two distinct outbox events and
therefore two distinct jobs.

## 8. Failure, retries, and manual recovery

### Outbox publisher

Outbox claims use a 30-second lease renewed every 10 seconds. A process crash
leaves the event `processing`; once `locked_until` passes, another publisher
can claim it. Failures get exponential delay, capped at 60 seconds, and after
ten attempts the row becomes `failed`.

To requeue an exhausted event, use its PostgreSQL outbox ID:

```powershell
docker compose -f compose.yaml -f compose.dev.yaml exec outbox-worker `
  npm run outbox:retry -- 57
```

`retry-outbox-event.js` changes only a failed row back to pending, resets its
attempt counter, and clears its lease/error. The publisher will process it
again. Its stable BullMQ IDs remain based on the same event ID.

### BullMQ worker

BullMQ retries ordinary failures up to three times with exponential backoff.
Stalled jobs are recovered using BullMQ's lock and
`EMPLOYEE_JOB_MAX_STALLED_COUNT`. The worker also listens for terminal failures
and writes them to PostgreSQL; it retries those writes and periodically
reconciles failed jobs that are still retained in Redis.

Inspect durable failures with:

```text
GET /api/employee-jobs/failures
```

Retry a selected operation using the returned `jobId`:

```powershell
docker compose -f compose.yaml -f compose.dev.yaml exec employee-jobs-worker `
  npm run employee-jobs:retry -- outbox-57-welcome
```

The recovery script resets a failed/pending operation to `pending`, then retries
the retained failed BullMQ job or recreates it from the stored `job_data` with
the same job ID. Keeping the same ID also keeps the same provider idempotency
key. If the external provider does not honor idempotency keys, manual retries
can repeat an external effect.

## 9. Monitoring functions and API responses

The API router is mounted at `/api/employee-jobs`. Its main endpoints are:

| Endpoint | Controller/service | Meaning |
|---|---|---|
| `POST /jobs` | `submitJob` | Persist one request in outbox; returns 202 accepted |
| `POST /jobs/bulk` | `submitBulkJobs` | Persist a batch in one outbox event |
| `GET /jobs/:jobId` | `getJob` → `getEmployeeJob` | Read BullMQ job; fall back to durable operation row after Redis removes it |
| `GET /jobs/:jobId/state` | `getJobState` → `getEmployeeJobState` | State from BullMQ, or operation table if the Redis job is gone |
| `GET /stats` | `getQueueStats` → `getEmployeeQueueCounts` | BullMQ waiting/active/completed/failed plus PostgreSQL durable failure count |
| `GET /failures` | `getFailedJobs` → `getFailedEmployeeJobs` | Latest durable failed operation records |

An accepted job ID might briefly have no BullMQ state because the outbox
publisher has not run yet. Once the worker starts the operation, PostgreSQL
also has an operation row. If BullMQ later removes an old completed job, the
monitoring service can still return the stored operation result/state.

## 10. Graceful shutdown: who closes what?

Each process handles its own signal and owns its own connections:

```mermaid
flowchart TD
    SIG[ SIGTERM / SIGINT ] --> API[API process]
    API --> A1[Stop accepting HTTP; close HTTP server]
    A1 --> A2[Close QueueEvents and Queue]
    A2 --> A3[Close employee invalidation subscriber]
    A3 --> A4[Quit shared Redis client]
    A4 --> A5[End PostgreSQL pool]

    SIG --> OUT[Outbox publisher]
    OUT --> O1[Stop claiming new batches]
    O1 --> O2[Finish current batch]
    O2 --> O3[Close BullMQ Queue]
    O3 --> O4[Quit Redis and PostgreSQL]

    SIG --> W[BullMQ worker]
    W --> W1[worker.close waits for active jobs]
    W1 --> W2[Wait for failure writes/reconciliation]
    W2 --> W3[Close Redis clients and PostgreSQL]
```

`employeeJobsWorker.shutdown(signal)` awaits `worker.close()`, which stops new
job acquisition and waits for active processors. It then waits for pending
failure writes/reconciliation and closes Redis/PostgreSQL. The outbox worker
sets `stopRequested`; it finishes already-claimed events before its main loop
exits. It does not claim another batch after that.

A hard kill (`SIGKILL`, machine loss, or container killed after its grace
period) cannot run shutdown code. That is why the outbox lease and BullMQ
stalled-job recovery still matter.

## 11. How to explore this code yourself

Start at these files and follow the calls in order:

1. Frontend form: [Employees page](./frontend/src/pages/Employees/index.jsx).
2. Employee API: [employee route](./backend/routes/employees.js) →
   [employee controller](./backend/controllers/employees.js).
3. Direct job API: [job route](./backend/routes/employeeJobs.js) →
   [job controller](./backend/controllers/employeeJobs.js) →
   [request submission service](./backend/services/employeeJobRequestSubmission.js).
4. Publisher: [outbox worker](./backend/workers/outboxWorker.js) →
   [job producer](./backend/services/employeeJobProducer.js).
5. Queue configuration: [queue](./backend/config/employeeQueue.js),
   [constants](./backend/config/employeeQueueConstants.js), and
   [BullMQ Redis connection](./backend/config/employeeQueueRedis.js).
6. Processing: [BullMQ worker](./backend/workers/employeeJobsWorker.js) →
   [processor](./backend/services/employeeJobProcessors.js) →
   [operation service](./backend/services/employeeJobOperations.js) →
   [mock provider adapter](./backend/services/employeeJobProviders.js).
7. Durable tables: [outbox migrations](./backend/migrations/004_create_outbox_events.sql)
   and [job reliability migration](./backend/migrations/005_employee_job_reliability.sql).
8. Monitoring and manual recovery:
   [monitoring service](./backend/services/employeeJobMonitoring.js),
   [job retry script](./backend/scripts/retry-employee-job.js), and
   [outbox retry script](./backend/scripts/retry-outbox-event.js).

The focused tests are in
[backend/tests/employeeJobReliability.test.js](./backend/tests/employeeJobReliability.test.js).
Run them from `backend` with `npm test`. They use a mocked database to exercise
request-key replay/conflict, completed-operation reuse, and timeout/retry
behavior; they are not a live PostgreSQL/Redis integration test.
