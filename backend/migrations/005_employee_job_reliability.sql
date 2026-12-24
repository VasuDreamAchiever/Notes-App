ALTER TABLE outbox_events
ADD COLUMN IF NOT EXISTS idempotency_key_hash TEXT;

CREATE UNIQUE INDEX IF NOT EXISTS idx_outbox_idempotency_key_hash
ON outbox_events (idempotency_key_hash)
WHERE idempotency_key_hash IS NOT NULL;

CREATE TABLE IF NOT EXISTS employee_job_operations (
  job_id TEXT PRIMARY KEY,
  employee_id INTEGER NOT NULL,
  job_type TEXT NOT NULL,
  job_data JSONB NOT NULL,
  provider_idempotency_key TEXT NOT NULL UNIQUE,
  status TEXT NOT NULL DEFAULT 'pending',
  attempts INTEGER NOT NULL DEFAULT 0,
  locked_by TEXT,
  locked_until TIMESTAMPTZ,
  result JSONB,
  last_error TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  completed_at TIMESTAMPTZ,
  failed_at TIMESTAMPTZ,
  CHECK (status IN ('pending', 'processing', 'completed', 'failed'))
);

ALTER TABLE employee_job_operations
ADD COLUMN IF NOT EXISTS job_data JSONB;

CREATE INDEX IF NOT EXISTS idx_employee_job_operations_failed
ON employee_job_operations (failed_at, job_id)
WHERE status = 'failed';
