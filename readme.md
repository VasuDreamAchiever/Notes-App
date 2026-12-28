# React + Vite

This template provides a minimal setup to get React working in Vite with HMR and some ESLint rules.

Currently, two official plugins are available:

- [@vitejs/plugin-react](https://github.com/vitejs/vite-plugin-react/blob/main/packages/plugin-react) uses [Babel](https://babeljs.io/) for Fast Refresh
- [@vitejs/plugin-react-swc](https://github.com/vitejs/vite-plugin-react/blob/main/packages/plugin-react-swc) uses [SWC](https://swc.rs/) for Fast Refresh

## BullMQ employee job practice (Assignments 1-3)

For a code-by-code explanation of the call flow, payloads, hashing, PostgreSQL
checks, locks, retries, and shutdown behavior, see
[bullmq-workflow-guide.md](./bullmq-workflow-guide.md).

The employee onboarding workflow, separate critical/standard worker lanes,
scheduled reminder, synthetic bulk importer, monitoring, and worker
experiments are described in
[employee-onboarding-workload-guide.md](./employee-onboarding-workload-guide.md).

The Express API, PostgreSQL database, and existing Redis cache remain unchanged in responsibility. Employee creation commits its existing PostgreSQL outbox event; the outbox worker publishes cache invalidations and enqueues two idempotent BullMQ jobs from that event. Direct job submissions also first commit a PostgreSQL outbox event, so an unavailable Redis queue does not lose an accepted request. A separate BullMQ worker process simulates PDF generation and welcome email delivery. Both the existing Redis clients and BullMQ use `REDIS_URL`; BullMQ uses its own ioredis connection because it requires Redis connections configured for blocking jobs. No PDF or email service is integrated.

The worker records each job in `employee_job_operations`, using the BullMQ job ID as its unique operation key. It atomically claims that row under a database lease, stores the result, and keeps terminal failures for inspection/retry. Each provider adapter receives a stable `idempotencyKey` equal to the job ID and an abort signal. **The adapters are mocks:** they do not call a real provider, and their deterministic mock request ID is not a real provider-side deduplication guarantee. When integrating a provider, send this key through the provider's idempotency mechanism (if supported); otherwise a provider success followed by a worker crash cannot be made exactly-once by PostgreSQL and BullMQ alone.

`POST /api/employee-jobs/jobs` and `/jobs/bulk` accept an optional `Idempotency-Key` header. Repeating the same key and payload returns the original job IDs; reusing the key with a different payload returns HTTP 409. Without that header, each request is a new submission. This request deduplication is separate from the stable job IDs used when the outbox publisher retries.

### Start the services

Start the existing application and one BullMQ worker:

```powershell
docker compose -f compose.yaml -f compose.dev.yaml up --build
```

For three independent worker processes, run this instead:

```powershell
docker compose -f compose.yaml -f compose.dev.yaml up --build --scale employee-jobs-worker=3
```

The workers are separate containers/processes and compete for jobs on the same queue. Set `EMPLOYEE_WORKER_CONCURRENCY` to `1`, `2`, or `5` in the shell or root `.env` before starting them to compare concurrency. For example:

```powershell
$env:EMPLOYEE_WORKER_CONCURRENCY = "2"
docker compose -f compose.yaml -f compose.dev.yaml up --build --force-recreate --scale employee-jobs-worker=3
```

Change the value to `1` and `5` and repeat the run. `PDF_GENERATION_DELAY_MS` and `WELCOME_EMAIL_DELAY_MS` control simulation durations. `EMPLOYEE_JOB_TIMEOUT_MS` controls the processor timeout; `EMPLOYEE_JOB_LOCK_DURATION_MS` controls BullMQ's worker lock, and `EMPLOYEE_JOB_MAX_STALLED_COUNT` limits stalled recoveries. Worker logs include process ID, job ID, start/end timestamps, and processing duration. For each run, take the earliest job start and latest completion from the 100 job logs; throughput is `100 / elapsed seconds`. Compare that rate and the per-job durations across the three configurations.

### Submit and inspect jobs

Creating an employee through `POST /api/employees` records a durable outbox event in the same PostgreSQL transaction. The outbox worker asynchronously places one PDF job and one welcome-email job on the employee queue; the API does not wait for either simulated task to complete.

Submit one job (job type is `employee-pdf` or `welcome-email`):

```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:8081/api/employee-jobs/jobs `
  -Headers @{ "Idempotency-Key" = "pdf-report-for-employee-1-demo" } `
  -ContentType "application/json" -Body '{"employeeId":1,"type":"employee-pdf"}'
```

The response is `accepted`: it confirms PostgreSQL durably accepted the request, not that Redis already has the job. The outbox publisher adds it asynchronously, so an immediate job lookup may return 404 briefly. Re-send the same request with the same `Idempotency-Key` if the response is lost.

Submit a batch of up to 100 jobs (replace employee ID `1` with an existing employee ID; reuse the same key only when retrying this exact batch):

```powershell
$jobs = for ($i = 0; $i -lt 100; $i++) {
  @{ employeeId = 1; type = if ($i % 2 -eq 0) { "employee-pdf" } else { "welcome-email" } }
}
Invoke-RestMethod -Method Post -Uri http://localhost:8081/api/employee-jobs/jobs/bulk `
  -Headers @{ "Idempotency-Key" = "demo-employee-1-batch-2026-01" } `
  -ContentType "application/json" -Body (@{ jobs = @($jobs) } | ConvertTo-Json -Depth 4)
```

Inspect a job (including its payload and result), its state, or queue counts:

```text
GET /api/employee-jobs/jobs/{jobId}
GET /api/employee-jobs/jobs/{jobId}/state
GET /api/employee-jobs/stats
GET /api/employee-jobs/failures
```

Completed jobs are retained (up to 1,000) and failed BullMQ jobs (up to 5,000) for monitoring. The operation table remains after BullMQ removes a job, so job lookup can still show its durable result/state. Queue events are consumed by the API process and logged. Set the same `EMPLOYEE_WORKER_CONCURRENCY` value for all scaled workers when comparing configurations.

### Failure and recovery behavior

- Employee creation inserts the employee and its outbox event in one PostgreSQL transaction. A failure before commit rolls back both; a successful commit leaves the event pending even if Redis is unavailable.
- The frontend's employee-create request does not yet accept an HTTP idempotency key. A repeat with the same email is rejected by PostgreSQL's unique email index (HTTP 409), so it cannot create a second employee or welcome-job outbox event; it does not replay the original HTTP 201 response.
- Outbox publishers claim rows with `FOR UPDATE SKIP LOCKED` and a renewable lease. A crash allows an expired lease to be reclaimed. Re-enqueue uses stable IDs derived from the event ID, and outbox retries are bounded with exponential delay.
- Direct job submissions also go to that outbox. The optional `Idempotency-Key` hash and request fingerprint are stored in the same row; a repeated key returns the original job IDs, while a changed payload is rejected.
- BullMQ recovers stalled jobs using its locks and configured stalled limit. The processor also enforces a timeout and abort signal. The mock adapters honor the signal; any real adapter must pass it to an abortable client. A JavaScript CPU-bound task can block the event loop, so BullMQ stalled recovery—not the timer—detects that case.
- The database operation row is claimed atomically by job ID. A duplicate processor reuses a saved completed result or waits for the current lease. Temporary provider errors are retried by BullMQ with exponential backoff; permanent provider errors should be thrown as `EmployeeJobProviderError` with `{ permanent: true }`, which becomes BullMQ's unrecoverable failure. Exhausted/stalled jobs are recorded as durable `failed` operations and listed by `/api/employee-jobs/failures`.
- A provider may succeed just before the worker crashes and before PostgreSQL records completion. The retry sends the **same provider idempotency key**. This prevents duplicate side effects only if the real provider honors that key; without provider support, true exactly-once delivery is not guaranteed.
- `SIGTERM` closes the BullMQ worker gracefully and waits for active jobs. The outbox publisher stops claiming new batches and finishes its current work before closing PostgreSQL and Redis connections.

To manually retry a durable failed job, use its ID from `/api/employee-jobs/failures`:

```powershell
docker compose -f compose.yaml -f compose.dev.yaml exec employee-jobs-worker `
  npm run employee-jobs:retry -- outbox-57-welcome
```

The command resets the failed operation to pending and retries the retained BullMQ job, or recreates it with the original payload and same ID if BullMQ already removed it. Provider idempotency remains the responsibility of the real provider adapter.

The outbox table also keeps publisher events that exhausted their ten attempts with `status = 'failed'`. Inspect them in PostgreSQL and return a selected event to pending with:

```powershell
docker compose -f compose.yaml -f compose.dev.yaml exec outbox-worker `
  npm run outbox:retry -- 57
```

## Expanding the ESLint configuration

If you are developing a production application, we recommend using TypeScript with type-aware lint rules enabled. Check out the [TS template](https://github.com/vitejs/vite/tree/main/packages/create-vite/template-react-ts) for information on how to integrate TypeScript and [`typescript-eslint`](https://typescript-eslint.io) in your project.
