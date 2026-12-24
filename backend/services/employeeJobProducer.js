const { randomUUID } = require("node:crypto");
const { employeeQueue } = require("../config/employeeQueue");
const { EMPLOYEE_JOB_TYPES } = require("../config/employeeQueueConstants");

function createJob(type, employee, jobId) {
  const name =
    type === EMPLOYEE_JOB_TYPES.PDF
      ? "Generate employee PDF"
      : "Send welcome email";
  return {
    name,
    data: {
      type,
      employeeId: Number(employee.id),
      name: employee.name,
      email: employee.email,
    },
    opts: jobId ? { jobId } : { jobId: `${type}-${randomUUID()}` },
  };
}

async function enqueueEmployeeJob(type, employee, jobId) {
  const job = createJob(type, employee, jobId);
  return employeeQueue.add(job.name, job.data, job.opts);
}

async function enqueueEmployeeJobs(jobs) {
  return employeeQueue.addBulk(
    jobs.map(({ type, employee, jobId }) => createJob(type, employee, jobId)),
  );
}

async function enqueueEmployeeCreatedJobs(event) {
  const employee = {
    id: Number(event.payload.employeeId ?? event.payload.id),
    name: event.payload.name,
    email: event.payload.email,
  };
  const eventId = event.id;
  return enqueueEmployeeJobs([
    {
      type: EMPLOYEE_JOB_TYPES.PDF,
      employee,
      jobId: `outbox-${eventId}-pdf`,
    },
    {
      type: EMPLOYEE_JOB_TYPES.WELCOME_EMAIL,
      employee,
      jobId: `outbox-${eventId}-welcome`,
    },
  ]);
}

async function enqueueSubmittedEmployeeJobs(event) {
  const jobs = event.payload?.jobs;
  if (!Array.isArray(jobs) || jobs.length === 0) {
    throw new Error(`Outbox event ${event.id} has no employee jobs`);
  }
  return enqueueEmployeeJobs(
    jobs.map((job, index) => ({
      type: job.type,
      employee: {
        id: Number(job.employeeId),
        name: job.name,
        email: job.email,
      },
      jobId: `outbox-${event.id}-${index}`,
    })),
  );
}

module.exports = {
  enqueueEmployeeJob,
  enqueueEmployeeJobs,
  enqueueEmployeeCreatedJobs,
  enqueueSubmittedEmployeeJobs,
};
