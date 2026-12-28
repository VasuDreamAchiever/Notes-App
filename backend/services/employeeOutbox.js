async function enqueueEmployeeOutboxEvent(
  client,
  eventType,
  employee,
  previousDepartment = null,
) {
  const payload = {
    employeeId: employee.id,
    version: employee.version,
    previousDepartment,
    department: employee.department,
    ...(eventType === "EMPLOYEE_CREATED"
      ? { name: employee.name, email: employee.email }
      : {}),
  };

  await client.query(
    `INSERT INTO outbox_events (
       event_type,
       aggregate_type,
       aggregate_id,
       payload
     )
     VALUES ($1, 'employee', $2, $3::jsonb)`,
    [eventType, employee.id, JSON.stringify(payload)],
  );
}

module.exports = {
  enqueueEmployeeOutboxEvent,
};
