# Employee onboarding, workload lanes, and scheduled reminders

This guide documents the onboarding flow added to the existing employee
application. It reuses the Express API, PostgreSQL outbox, existing Redis
infrastructure, and BullMQ conventions; it does not add a separate application.
PDF, account, email, manager notification, and reminder providers are
simulations. No real PDF or message is generated or sent.

For the original employee-job implementation, idempotency hashing, and
provider-failure details, see [bullmq-workflow-guide.md](./bullmq-workflow-guide.md).

## What happens when an employee is created

```mermaid
sequenceDiagram
    participant UI as Existing frontend
    participant API as Express API
    participant PG as PostgreSQL
    participant Outbox as outbox-worker process
    participant Redis as Redis / BullMQ
    participant Orchestrator as onboarding orchestration worker
    participant Workers as task worker processes

    UI->>API: POST /api/employees
    API->>PG: BEGIN + admission lock + active-workflow cap
    API->>PG: Insert employee, cache outbox event,<br/>workflow, onboarding outbox event,<br/>4 required operations + reminder operation
    API->>PG: COMMIT
    API-->>UI: 201 employee + onboardingWorkflowId
    Outbox->>PG: Claim pending events (SKIP LOCKED + lease)
    Outbox->>Redis: FlowProducer.add(parent + 4 children)
    Outbox->>Redis: Add delayed reminder with stable job ID
    Outbox->>PG: Mark onboarding event processed
    Redis->>Workers: Deliver independent child jobs
    Workers->>PG: Claim operation lease; record result/failure
    Redis->>Orchestrator: Release parent after required children finish
    Orchestrator->>PG: Mark workflow completed only if all 4 required tasks completed
```

### Functions and responsibilities

1. `createEmployee` in `backend/controllers/employees.js` validates the request,
   begins a PostgreSQL transaction, and calls `assertOnboardingAdmission`.
   Admission uses a transaction-scoped advisory lock so concurrent API creates
   and imports cannot both pass the active-workflow cap using the same stale
   count.
2. In that same transaction, `enqueueEmployeeOutboxEvent` writes the existing
   `EMPLOYEE_CREATED` cache-invalidation event. `createOnboardingRequest`
   computes the next 9 AM weekday in `ONBOARDING_TIME_ZONE`, inserts the
   workflow and `ONBOARDING_REQUESTED` event, then pre-creates stable operation
   rows for the four required tasks and the reminder. Any SQL error rolls back
   the employee and all those rows together.
3. After commit, the API responds with the employee and `onboardingWorkflowId`.
   It does not wait for Redis or any task provider. If Redis is down, the
   committed outbox event remains available for a later publish.
4. `outboxWorker.js` claims rows with PostgreSQL row locks (`SKIP LOCKED`) and
   a renewable lease. For `ONBOARDING_REQUESTED`, it calls
   `enqueueEmployeeOnboardingFlow`. `FlowProducer.add` creates one parent job
   and four dependent child jobs. `ensureOnboardingReminder` adds the delayed
   reminder to the orchestration queue. The stable IDs are derived from the
   outbox event ID, so a publisher retry does not intentionally create new
   logical tasks.
5. The orchestration worker handles the parent. Each task worker handles only
   its configured queue and calls `processOnboardingTask`; that function
   validates the payload, claims the PostgreSQL operation using
   `startEmployeeJobOperation`, calls the simulated adapter, and persists the
   result or classified failure. The parent finalizes lifecycle status through
   `updateOnboardingWorkflowFromOperations`.
6. The delayed reminder is not a fifth required onboarding step. When it runs,
   it checks the workflow status again and records a skipped result if
   onboarding is already complete. The schedule skips Saturday and Sunday;
   public holidays are not modeled.

### Payloads, locks, and idempotency

The onboarding outbox payload contains `workflowId`, `employeeId`, employee
name/email, `managerEmail`, `priority`, `reminderDueAt`, and
`businessTimezone`. Every BullMQ task also contains `eventId`, `taskType`, and
`idempotencyKey`. A task key has the form
`onboarding-<outboxEventId>-<taskType>`; it is used as the BullMQ job ID and as
the operation's `provider_idempotency_key`.

The unique `employee_job_operations.job_id` row is the durable business
operation record. Its atomic insert/upsert claims `pending` work or work whose
`processing` lease expired. A second worker seeing a live lease waits; one
seeing `completed` reuses the saved result; one seeing `failed` does not repeat
the provider call. Completion and failure updates require the random
`locked_by` claim token, so an expired former owner cannot overwrite a newer
owner's result.

The adapters in `backend/services/onboardingProviders.js` are mocks and echo
the idempotency key. A real provider integration must pass the same key to the
provider's own idempotency feature when available. PostgreSQL and BullMQ cannot
prevent a duplicate external side effect if the provider succeeded but the
worker crashed before storing that success and the provider does not support
idempotency or reconciliation.

## Processes and queue isolation

`outbox-worker` and onboarding workers have different responsibilities and
both are needed:

- The API writes durable intent to PostgreSQL; it does not add jobs directly.
- `outbox-worker` publishes committed events to BullMQ and also preserves the
  existing employee-cache invalidation work.
- `onboarding-orchestration-worker` processes the FlowProducer parent and the
  delayed reminder.
- Each workload has separate `standard` and `critical` queues and worker
  services: PDF, welcome email, account, and manager notification. That is
  eight task-worker services plus the orchestration service. Critical tasks
  therefore have separate worker capacity from standard/bulk work.
- `employee-jobs-worker` is the pre-existing worker for the original
  `/api/employee-jobs/jobs` API. It is not a substitute for onboarding workers.
  Keep it running when you want to test that existing direct-job API.

All processes use `REDIS_URL` and the existing Redis connection helper.
BullMQ's own ioredis connections are separate client connections because
BullMQ requires blocking-compatible connection options; they connect to the
same Redis service and do not replace the cache clients.

## Start and submit an onboarding request

With the project's development Compose stack:

```powershell
docker compose -f compose.yaml -f compose.dev.yaml up --build
```

The API is exposed through the development load balancer at
`http://localhost:8081`. The frontend still uses the same employee-create
route. To test it directly:

```powershell
$created = Invoke-RestMethod -Method Post -Uri http://localhost:8081/api/employees `
  -ContentType "application/json" `
  -Body '{"name":"BullMQ Demo","email":"bullmq-demo@example.test","department":"Practice","jobTitle":"Engineer","onboardingPriority":"critical"}'
$created | ConvertTo-Json -Depth 5
$workflowId = $created.onboardingWorkflowId
```

The `201` means PostgreSQL committed the employee and workflow request. It does
not mean background processing is finished. Inspect lifecycle and child
operations using the returned ID:

```powershell
Invoke-RestMethod "http://localhost:8081/api/employee-jobs/onboarding/workflows/$workflowId" |
  ConvertTo-Json -Depth 8
Invoke-RestMethod "http://localhost:8081/api/employee-jobs/onboarding/stats" |
  ConvertTo-Json -Depth 8
```

Notice the workflow move from `pending` to `processing` to `completed`, and
each child operation's status, attempts, duration, and mock result. Queue
statistics include waiting, active, delayed, completed, failed, and
waiting-for-children counts, oldest waiting age, configured concurrency, and
global rate/concurrency settings. If there are no workers, PostgreSQL still
shows the accepted workflow and Redis queues accumulate waiting work.

## Bulk import and workload experiments

The importer creates synthetic test employees in transaction chunks and
produces the same cache and onboarding outbox events as the API. It skips
existing synthetic emails on rerun. Set a distinct run ID when you want a
fresh data set:

```powershell
docker compose -f compose.yaml -f compose.dev.yaml exec backend `
  npm run onboarding:import -- 1000 practice-run-01
```

The default chunk size is `ONBOARDING_IMPORT_CHUNK_SIZE=50`. Each imported
employee schedules four required tasks plus one delayed reminder. The active
workflow limit defaults to 1,000; completed workflows no longer count against
it. Confirm the configured limit before importing more than 1,000 employees.

To compare three independent worker processes competing on the same PDF
standard queue, use the same local concurrency on each process and scale that
service:

```powershell
$env:ONBOARDING_PDF_WORKER_CONCURRENCY = "1"
docker compose -f compose.yaml -f compose.dev.yaml up -d --force-recreate --scale onboarding-pdf-worker=3
```

Repeat with concurrency `2` and `5`, importing the same number of employees
under a new run ID for each experiment. Use the same task delay, global
concurrency/rate limit, database, Redis, and machine conditions for fair
comparison. Do not compare only task duration: also record when the first job
starts and the last finishes. Approximate queue throughput as
`number of completed PDF tasks / elapsed seconds`; compare that with average
task duration and `oldestWaitingJobAgeMs` from the stats endpoint. The logs
include worker process ID, job ID, start/end timestamps, and duration.
Global concurrency and global rate limits cap the combined replicas, so
raising local concurrency beyond those values may not improve throughput.

Bulk priority uses the standard lane with a lower BullMQ priority than normal
work. The separate critical queues keep critical work from competing for
standard capacity; they do not guarantee that critical work bypasses a
provider's external rate limit.

## Configuration and safe failure tests

Relevant environment variables are in the root and backend `.env.example`
files. Compose supplies defaults for manager mock address, business timezone,
simulation delays, active-workflow cap, task timeouts, worker concurrency,
global concurrency, and rate limits. Failure modes default to `none`.

For a retryable simulation, set
`ONBOARDING_WELCOME_EMAIL_FAILURE_MODE=transient`; it fails the first attempt
and then succeeds on retry. For a terminal simulated rejection, set it to
`permanent`; the workflow becomes `action_required`, and the durable task
failure is visible from the workflow detail and failures endpoint:

```text
GET /api/employee-jobs/failures
POST /api/employee-jobs/onboarding/workflows/{workflowId}/tasks/welcome-email/retry
POST /api/employee-jobs/onboarding/workflows/{workflowId}/tasks/orchestration/retry
```

Retry a task before retrying orchestration. The recovery path preserves
completed sibling results and reuses the same task ID/idempotency key. Change
the failure mode back to `none` and recreate the worker service before retrying
a permanent mock failure.

Stop one worker with Compose and observe that its active job is retried after
the BullMQ lock/stalled recovery. Send `SIGTERM`/stop the container normally
and observe the worker drain active jobs and close queue, Redis, and PostgreSQL
connections. A worker does not make an unabortable real provider request safe;
real adapters should pass the abort signal and provider idempotency key where
supported.

The automated checks are run from `backend` with `npm test`. They validate
payload/job-ID formation, durable operation creation, simulated transient
retry, admission rejection, and timezone/weekday scheduling. They do not
replace a live PostgreSQL + Redis + multi-process Compose experiment; record
actual throughput from the environment where the experiment is run.
