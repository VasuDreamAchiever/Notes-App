const { pool } = require("../config/db");
const {
  getJson,
  setJson,
  getVersionedEmployee,
  publishEmployeeIfNewer,
} = require("../config/redis");
const {
  getLocalEmployee,
  getLocalCacheGeneration,
  setLocalEmployeeIfGeneration,
  deleteLocalEmployee,
} = require("../config/employeeLocalCache");
const { getDashboardData } = require("../services/dashboardCache");
const { enqueueEmployeeOutboxEvent } = require("../services/employeeOutbox");
const {
  assertOnboardingAdmission,
  createOnboardingRequest,
  isOnboardingPriority,
} = require("../services/employeeOnboarding");

const EMPLOYEE_FIELDS = `
  id,
  name,
  email,
  department,
  job_title AS "jobTitle",
  version,
  created_at AS "createdAt",
  updated_at AS "updatedAt"
`;

const requestLogger = (req) => (message) =>
  console.log(`[Instance: ${req.instanceId}] ${message}`);

async function queryDatabase(req, operation, query, values = []) {
  const log = requestLogger(req);
  log(`[Database] ${operation} started.`);
  try {
    const result = await pool.query(query, values);
    log(`[Database] ${operation} completed; rows=${result.rowCount}.`);
    return result;
  } catch (error) {
    log(`[Database] ${operation} failed: ${error.message}`);
    throw error;
  }
}

function isValidId(id) {
  return /^\d+$/.test(id) && Number(id) > 0;
}

function validateEmployeeInput(body, partial = false) {
  if (!body || typeof body !== "object" || Array.isArray(body)) {
    return { error: "Request body must be an object" };
  }

  const fields = ["name", "email", "department", "jobTitle"];
  const providedFields = fields.filter((field) => body[field] !== undefined);
  if (partial && providedFields.length === 0) {
    return { error: "Provide at least one employee field to update" };
  }

  if (!partial && fields.some((field) => !String(body[field] || "").trim())) {
    return { error: "Name, email, department, and job title are required" };
  }

  const values = {};
  for (const field of providedFields) {
    if (typeof body[field] !== "string") {
      return { error: `${field} must be a string` };
    }
    values[field] = body[field].trim();
    if (field !== "jobTitle" && !values[field]) {
      return { error: `${field} cannot be empty` };
    }
  }

  if (values.email && !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(values.email)) {
    return { error: "Email address is invalid" };
  }

  return { values };
}

function departmentCacheKey(department) {
  return `employees:department:v2:${encodeURIComponent(department.trim().toLowerCase())}`;
}

async function fetchEmployees(req, cacheKey, query, values = []) {
  const log = requestLogger(req);
  const cached = await getJson(cacheKey, log);
  if (cached !== null) {
    return cached;
  }

  const { rows } = await queryDatabase(req, "Fetch employees", query, values);
  await setJson(cacheKey, rows, 60, log);
  return rows;
}

function delayEmployeeCacheRead(req) {
  const delayMs = Number(process.env.EMPLOYEE_CACHE_READ_DELAY_MS || 0);
  if (
    process.env.NODE_ENV !== "development" ||
    !Number.isFinite(delayMs) ||
    delayMs <= 0
  ) {
    return Promise.resolve();
  }

  requestLogger(req)(
    `[Practice] Delaying employee cache population by ${delayMs}ms.`,
  );
  return new Promise((resolve) => setTimeout(resolve, delayMs));
}

async function listEmployees(req, res) {
  try {
    const employees = await fetchEmployees(
      req,
      "employees:all:v2",
      `SELECT ${EMPLOYEE_FIELDS}
       FROM employees
       ORDER BY name ASC, id ASC`,
    );
    res.json(employees);
  } catch (error) {
    res.status(500).json({
      message: "Server error while fetching employees",
      error: error.message,
    });
  }
}

async function listEmployeesByDepartment(req, res) {
  const department = String(req.params.department || "").trim();
  if (!department) {
    return res.status(400).json({ message: "Department is required" });
  }

  try {
    const employees = await fetchEmployees(
      req,
      departmentCacheKey(department),
      `SELECT ${EMPLOYEE_FIELDS}
       FROM employees
       WHERE LOWER(department) = LOWER($1)
       ORDER BY name ASC, id ASC`,
      [department],
    );
    res.json(employees);
  } catch (error) {
    res.status(500).json({
      message: "Server error while fetching department employees",
      error: error.message,
    });
  }
}

async function getDashboardSummary(req, res) {
  const log = requestLogger(req);
  const cacheKey = "employees:dashboard:summary";

  try {
    const summary = await getDashboardData(
      cacheKey,
      async () => {
        const { rows } = await queryDatabase(
          req,
          "Fetch employee dashboard summary",
          `SELECT COUNT(*)::INTEGER AS "totalEmployees",
                  COUNT(DISTINCT department)::INTEGER AS "departmentCount"
           FROM employees`,
        );
        return rows[0];
      },
      log,
    );
    res.json(summary);
  } catch (error) {
    res.status(error.statusCode || 500).json({
      message: error.statusCode
        ? "Dashboard cache is busy or unavailable"
        : "Server error while fetching employee summary",
      error: error.message,
    });
  }
}

async function getEmployeeById(req, res) {
  if (!isValidId(req.params.id)) {
    return res
      .status(400)
      .json({ message: "Employee id must be a positive integer" });
  }

  const log = requestLogger(req);
  try {
    const localEmployee = getLocalEmployee(req.params.id);
    if (localEmployee !== undefined) {
      log(`[Local LRU] Employee ${req.params.id}: hit.`);
      return res.json(localEmployee);
    }
    log(`[Local LRU] Employee ${req.params.id}: miss.`);

    let readGeneration = getLocalCacheGeneration();
    const cached = await getVersionedEmployee(req.params.id, log);
    if (cached !== null) {
      if (setLocalEmployeeIfGeneration(cached, readGeneration)) {
        return res.json(cached);
      }

      log(
        `[Local LRU] Employee ${req.params.id} was invalidated while loading; rechecking shared cache.`,
      );
      readGeneration = getLocalCacheGeneration();
      const refreshed = await getVersionedEmployee(req.params.id, log);
      if (
        refreshed !== null &&
        setLocalEmployeeIfGeneration(refreshed, readGeneration)
      ) {
        return res.json(refreshed);
      }
    }

    for (let attempt = 0; attempt < 3; attempt += 1) {
      readGeneration = getLocalCacheGeneration();
      const { rows } = await queryDatabase(
        req,
        "Fetch employee by id",
        `SELECT ${EMPLOYEE_FIELDS} FROM employees WHERE id = $1`,
        [req.params.id],
      );
      if (rows.length === 0) {
        return res.status(404).json({ message: "Employee not found" });
      }

      const employee = rows[0];
      if (attempt === 0) {
        await delayEmployeeCacheRead(req);
      }

      const publishResult = await publishEmployeeIfNewer(employee, log);
      if (publishResult === "published" || publishResult === "unavailable") {
        if (setLocalEmployeeIfGeneration(employee, readGeneration)) {
          return res.json(employee);
        }

        log(
          `[Local LRU] Employee ${employee.id} was invalidated during cache fill; checking shared cache again.`,
        );
        readGeneration = getLocalCacheGeneration();
        const refreshed = await getVersionedEmployee(employee.id, log);
        if (
          refreshed !== null &&
          setLocalEmployeeIfGeneration(refreshed, readGeneration)
        ) {
          return res.json(refreshed);
        }
        continue;
      }

      log(
        `[Cache] Employee ${employee.id} version ${employee.version} lost the cache-version race; checking for the newer version.`,
      );
      readGeneration = getLocalCacheGeneration();
      const newerCachedEmployee = await getVersionedEmployee(employee.id, log);
      if (
        newerCachedEmployee !== null &&
        setLocalEmployeeIfGeneration(newerCachedEmployee, readGeneration)
      ) {
        return res.json(newerCachedEmployee);
      }
    }

    log(
      `[Cache] Employee ${req.params.id} changed repeatedly during the read; returning the latest database result.`,
    );
    const { rows } = await queryDatabase(
      req,
      "Final employee read after cache race",
      `SELECT ${EMPLOYEE_FIELDS} FROM employees WHERE id = $1`,
      [req.params.id],
    );
    if (rows.length === 0) {
      return res.status(404).json({ message: "Employee not found" });
    }
    res.json(rows[0]);
  } catch (error) {
    res.status(500).json({
      message: "Server error while fetching employee",
      error: error.message,
    });
  }
}

async function createEmployee(req, res) {
  const validation = validateEmployeeInput(req.body);
  if (validation.error) {
    return res.status(400).json({ message: validation.error });
  }
  const onboardingPriority = req.body.onboardingPriority || "normal";
  if (!isOnboardingPriority(onboardingPriority)) {
    return res.status(400).json({
      message: "onboardingPriority must be critical, normal, or bulk",
    });
  }

  const { name, email, department, jobTitle } = validation.values;
  const log = requestLogger(req);
  let client;
  let transactionStarted = false;
  try {
    client = await pool.connect();
    await client.query("BEGIN");
    transactionStarted = true;
    await assertOnboardingAdmission(client);

    log("[Database] Create employee started.");
    const { rows } = await client.query(
      `INSERT INTO employees (name, email, department, job_title)
       VALUES ($1, $2, $3, $4)
       RETURNING ${EMPLOYEE_FIELDS}`,
      [name, email.toLowerCase(), department, jobTitle],
    );
    const employee = rows[0];
    log(`[Database] Create employee completed; id=${employee.id}.`);

    log("[Database] Insert employee outbox event started.");
    await enqueueEmployeeOutboxEvent(client, "EMPLOYEE_CREATED", employee);
    log("[Database] Insert employee outbox event completed.");
    const onboarding = await createOnboardingRequest(
      client,
      employee,
      onboardingPriority,
    );

    await client.query("COMMIT");
    transactionStarted = false;
    deleteLocalEmployee(employee.id);
    res.status(201).json({
      ...employee,
      onboardingWorkflowId: onboarding.workflowId,
    });
  } catch (error) {
    log(`[Database] Create employee transaction failed: ${error.message}`);
    if (client && transactionStarted) {
      try {
        await client.query("ROLLBACK");
      } catch (rollbackError) {
        log(`[Database] Create employee rollback failed: ${rollbackError.message}`);
      }
    }

    if (error.code === "23505") {
      return res
        .status(409)
        .json({ message: "An employee with this email already exists" });
    }
    if (error.statusCode === 429) {
      return res.status(429).json({ message: error.message });
    }
    res.status(500).json({
      message: "Server error while creating employee",
      error: error.message,
    });
  } finally {
    if (client) {
      client.release();
    }
  }
}

async function updateEmployee(req, res) {
  if (!isValidId(req.params.id)) {
    return res
      .status(400)
      .json({ message: "Employee id must be a positive integer" });
  }

  const validation = validateEmployeeInput(req.body, true);
  if (validation.error) {
    return res.status(400).json({ message: validation.error });
  }
  const { expectedVersion } = req.body;
  if (!Number.isSafeInteger(expectedVersion) || expectedVersion < 1) {
    return res.status(400).json({
      message:
        "expectedVersion must be a positive integer from the employee record",
    });
  }

  let client;
  let transactionStarted = false;
  let previousDepartment;
  let employee;
  const log = requestLogger(req);

  try {
    log("[Database] Acquire employee update connection started.");
    client = await pool.connect();
    log("[Database] Acquire employee update connection completed.");
    log("[Database] Lock employee for update started.");
    await client.query("BEGIN");
    transactionStarted = true;
    const previousResult = await client.query(
      "SELECT department, version FROM employees WHERE id = $1 FOR UPDATE",
      [req.params.id],
    );
    log(
      `[Database] Lock employee for update completed; rows=${previousResult.rowCount}.`,
    );

    if (previousResult.rowCount === 0) {
      await client.query("ROLLBACK");
      transactionStarted = false;
      return res.status(404).json({ message: "Employee not found" });
    }

    const currentVersion = previousResult.rows[0].version;
    if (currentVersion !== expectedVersion) {
      await client.query("ROLLBACK");
      transactionStarted = false;
      return res.status(409).json({
        message:
          "Employee was changed by another request. Reload it before saving.",
        currentVersion,
      });
    }

    previousDepartment = previousResult.rows[0].department;
    const updates = [];
    const values = [];
    const columns = {
      name: "name",
      email: "email",
      department: "department",
      jobTitle: "job_title",
    };

    for (const [field, value] of Object.entries(validation.values)) {
      values.push(field === "email" ? value.toLowerCase() : value);
      updates.push(`${columns[field]} = $${values.length}`);
    }
    updates.push("version = version + 1", "updated_at = NOW()");
    values.push(req.params.id);
    values.push(expectedVersion);

    log("[Database] Update employee started.");
    const updatedResult = await client.query(
      `UPDATE employees
       SET ${updates.join(", ")}
       WHERE id = $${values.length - 1}
         AND version = $${values.length}
       RETURNING ${EMPLOYEE_FIELDS}`,
      values,
    );
    log(
      `[Database] Update employee completed; rows=${updatedResult.rowCount}.`,
    );

    employee = updatedResult.rows[0];
    log("[Database] Insert employee outbox event started.");
    await enqueueEmployeeOutboxEvent(
      client,
      "EMPLOYEE_UPDATED",
      employee,
      previousDepartment,
    );
    log("[Database] Insert employee outbox event completed.");

    await client.query("COMMIT");
    transactionStarted = false;
  } catch (error) {
    log(`[Database] Update employee failed: ${error.message}`);
    if (transactionStarted) {
      try {
        await client.query("ROLLBACK");
      } catch (rollbackError) {
        log(`[Database] Rollback failed: ${rollbackError.message}`);
      }
    }

    if (error.code === "23505") {
      return res
        .status(409)
        .json({ message: "An employee with this email already exists" });
    }
    return res.status(500).json({
      message: "Server error while updating employee",
      error: error.message,
    });
  } finally {
    if (client) {
      client.release();
    }
  }

  deleteLocalEmployee(employee.id);
  res.json(employee);
}

async function deleteEmployee(req, res) {
  if (!isValidId(req.params.id)) {
    return res
      .status(400)
      .json({ message: "Employee id must be a positive integer" });
  }

  const log = requestLogger(req);
  let client;
  let transactionStarted = false;
  try {
    client = await pool.connect();
    await client.query("BEGIN");
    transactionStarted = true;

    log("[Database] Delete employee started.");
    const { rows } = await client.query(
      `DELETE FROM employees
       WHERE id = $1
       RETURNING id, department, version`,
      [req.params.id],
    );
    log(`[Database] Delete employee completed; rows=${rows.length}.`);
    if (rows.length === 0) {
      await client.query("ROLLBACK");
      transactionStarted = false;
      return res.status(404).json({ message: "Employee not found" });
    }

    const deletedEmployee = {
      id: rows[0].id,
      version: rows[0].version + 1,
      department: null,
    };
    log("[Database] Insert employee outbox event started.");
    await enqueueEmployeeOutboxEvent(
      client,
      "EMPLOYEE_DELETED",
      deletedEmployee,
      rows[0].department,
    );
    log("[Database] Insert employee outbox event completed.");

    await client.query("COMMIT");
    transactionStarted = false;
    deleteLocalEmployee(rows[0].id);
    res.json({ message: "Employee deleted", id: rows[0].id });
  } catch (error) {
    log(`[Database] Delete employee transaction failed: ${error.message}`);
    if (client && transactionStarted) {
      try {
        await client.query("ROLLBACK");
      } catch (rollbackError) {
        log(`[Database] Delete employee rollback failed: ${rollbackError.message}`);
      }
    }

    res.status(500).json({
      message: "Server error while deleting employee",
      error: error.message,
    });
  } finally {
    if (client) {
      client.release();
    }
  }
}

module.exports = {
  listEmployees,
  listEmployeesByDepartment,
  getDashboardSummary,
  getEmployeeById,
  createEmployee,
  updateEmployee,
  deleteEmployee,
};
