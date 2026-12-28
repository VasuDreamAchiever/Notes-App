CREATE TABLE IF NOT EXISTS employee_onboarding_workflows (
  id UUID PRIMARY KEY,
  employee_id INTEGER NOT NULL UNIQUE,
  outbox_event_id BIGINT NOT NULL UNIQUE REFERENCES outbox_events(id),
  priority TEXT NOT NULL DEFAULT 'normal',
  status TEXT NOT NULL DEFAULT 'pending',
  reminder_due_at TIMESTAMPTZ NOT NULL,
  business_timezone TEXT NOT NULL,
  last_error TEXT,
  requested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  completed_at TIMESTAMPTZ,
  failed_at TIMESTAMPTZ,
  CHECK (priority IN ('critical', 'normal', 'bulk')),
  CHECK (status IN ('pending', 'processing', 'completed', 'failed', 'action_required'))
);

CREATE INDEX IF NOT EXISTS idx_employee_onboarding_status
ON employee_onboarding_workflows (status, requested_at);

ALTER TABLE employee_job_operations
ADD COLUMN IF NOT EXISTS onboarding_workflow_id UUID
  REFERENCES employee_onboarding_workflows(id);

ALTER TABLE employee_job_operations
ADD COLUMN IF NOT EXISTS duration_ms INTEGER;

ALTER TABLE employee_job_operations
ADD COLUMN IF NOT EXISTS failure_class TEXT;

CREATE INDEX IF NOT EXISTS idx_employee_job_operations_workflow
ON employee_job_operations (onboarding_workflow_id, job_type);

CREATE INDEX IF NOT EXISTS idx_employee_job_operations_completed
ON employee_job_operations (completed_at, job_type)
WHERE status = 'completed';
