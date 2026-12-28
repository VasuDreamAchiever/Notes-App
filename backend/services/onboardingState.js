const { pool } = require("../config/db");
const { ONBOARDING_TASK_TYPES } = require("../config/onboardingQueueConstants");

async function updateOnboardingWorkflowFromOperations(
  workflowId,
  { completeWhenAllSucceeded = false } = {},
) {
  const client = await pool.connect();
  let transactionStarted = false;
  try {
    await client.query("BEGIN");
    transactionStarted = true;
    const { rows: workflowRows } = await client.query(
      `SELECT id, status
       FROM employee_onboarding_workflows
       WHERE id = $1
       FOR UPDATE`,
      [workflowId],
    );
    if (workflowRows.length === 0) {
      throw new Error(`Onboarding workflow ${workflowId} was not found`);
    }
    if (workflowRows[0].status === "completed") {
      await client.query("COMMIT");
      transactionStarted = false;
      return "completed";
    }

    const { rows: taskRows } = await client.query(
      `SELECT job_type, status, failure_class
       FROM employee_job_operations
       WHERE onboarding_workflow_id = $1`,
      [workflowId],
    );
    const requiredTasks = taskRows.filter((task) =>
      ONBOARDING_TASK_TYPES.includes(task.job_type),
    );
    if (requiredTasks.length !== ONBOARDING_TASK_TYPES.length) {
      throw new Error(
        `Onboarding workflow ${workflowId} has ${requiredTasks.length} required task operations; expected ${ONBOARDING_TASK_TYPES.length}`,
      );
    }

    const failed = requiredTasks.filter((task) => task.status === "failed");
    const allCompleted = requiredTasks.every(
      (task) => task.status === "completed",
    );
    let status;
    if (failed.some((task) => task.failure_class === "permanent")) {
      status = "action_required";
    } else if (failed.length > 0) {
      status = "failed";
    } else if (
      ["failed", "action_required"].includes(workflowRows[0].status) &&
      !completeWhenAllSucceeded
    ) {
      status = workflowRows[0].status;
    } else if (allCompleted) {
      status = completeWhenAllSucceeded ? "completed" : "processing";
    } else {
      status = requiredTasks.some((task) => task.status === "processing")
        ? "processing"
        : "pending";
    }

    const { rows } = await client.query(
      `UPDATE employee_onboarding_workflows
       SET status = $2,
           last_error = CASE
             WHEN $2 IN ('failed', 'action_required') THEN (
               SELECT string_agg(last_error, '; ')
               FROM employee_job_operations
               WHERE onboarding_workflow_id = $1
                 AND status = 'failed'
             )
             ELSE NULL
           END,
           completed_at = CASE WHEN $2 = 'completed' THEN NOW() ELSE NULL END,
           failed_at = CASE
             WHEN $2 IN ('failed', 'action_required') THEN NOW()
             ELSE NULL
           END,
           updated_at = NOW()
       WHERE id = $1
       RETURNING status`,
      [workflowId, status],
    );
    await client.query("COMMIT");
    transactionStarted = false;
    return rows[0].status;
  } catch (error) {
    if (transactionStarted) {
      try {
        await client.query("ROLLBACK");
      } catch (rollbackError) {
        console.error("[Onboarding state] Rollback failed:", rollbackError);
      }
    }
    throw error;
  } finally {
    client.release();
  }
}

async function listOnboardingWorkflowsNeedingReconciliation(limit = 100) {
  const { rows } = await pool.query(
    `SELECT id
     FROM employee_onboarding_workflows
     WHERE status IN ('pending', 'processing')
     ORDER BY requested_at
     LIMIT $1`,
    [limit],
  );
  return rows.map((row) => row.id);
}

async function getOnboardingOutboxEvent(workflowId) {
  const { rows } = await pool.query(
    `SELECT e.*
     FROM employee_onboarding_workflows w
     JOIN outbox_events e ON e.id = w.outbox_event_id
     WHERE w.id = $1`,
    [workflowId],
  );
  return rows[0] || null;
}

async function markOnboardingParentFailed(workflowId, error) {
  await pool.query(
    `UPDATE employee_onboarding_workflows
     SET status = 'failed',
         last_error = $2,
         failed_at = NOW(),
         updated_at = NOW()
     WHERE id = $1
       AND status NOT IN ('completed', 'action_required')`,
    [workflowId, String(error.message || error)],
  );
}

async function getOnboardingWorkflowStatus(workflowId) {
  const { rows } = await pool.query(
    "SELECT status FROM employee_onboarding_workflows WHERE id = $1",
    [workflowId],
  );
  return rows[0]?.status || null;
}

async function getOnboardingReminderOperation(workflowId) {
  const { rows } = await pool.query(
    `SELECT job_id AS "jobId",
            job_data AS data,
            status,
            locked_until AS "lockedUntil"
     FROM employee_job_operations
     WHERE onboarding_workflow_id = $1
       AND job_type = 'onboarding-reminder'`,
    [workflowId],
  );
  return rows[0] || null;
}

async function completeSkippedOnboardingReminder(workflowId) {
  await pool.query(
    `UPDATE employee_job_operations
     SET status = 'completed',
         result = $2::jsonb,
         duration_ms = 0,
         last_error = NULL,
         completed_at = NOW(),
         updated_at = NOW()
     WHERE onboarding_workflow_id = $1
       AND job_type = 'onboarding-reminder'
       AND status = 'pending'`,
    [
      workflowId,
      JSON.stringify({
        status: "skipped",
        reason: "onboarding-already-completed",
        simulated: true,
      }),
    ],
  );
}

module.exports = {
  updateOnboardingWorkflowFromOperations,
  listOnboardingWorkflowsNeedingReconciliation,
  getOnboardingOutboxEvent,
  markOnboardingParentFailed,
  getOnboardingWorkflowStatus,
  getOnboardingReminderOperation,
  completeSkippedOnboardingReminder,
};
