const { createClient } = require("redis");

const redis = createClient({
  url: process.env.REDIS_URL || "redis://127.0.0.1:6379",
});
const EMPLOYEE_INVALIDATION_CHANNEL = "employee:invalidation";
const releaseLockScript = `
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
`;
const deleteRawIfMatchScript = `
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
`;

redis.on("error", (error) => {
  console.error("Redis client error:", error);
});

async function connectRedis() {
  if (!redis.isOpen) {
    console.log("[Redis] Connecting...");
    await redis.connect();
    console.log("[Redis] Connected.");
  }
}

async function disconnectRedis() {
  if (redis.isOpen) {
    await redis.quit();
  }
}

async function getJson(key, log = console.log) {
  log(`[Redis] GET ${key} started.`);
  try {
    const value = await redis.get(key);
    if (value === null) {
      log(`[Redis] GET ${key} completed: cache miss.`);
      return null;
    }

    log(`[Redis] GET ${key} completed: cache hit.`);
    return JSON.parse(value);
  } catch (error) {
    // Treat Redis failures as cache misses; the API can still read PostgreSQL.
    log(`[Redis] GET ${key} failed: ${error.message}`);
    return null;
  }
}

async function setJson(key, value, ttlSeconds = 60, log = console.log) {
  log(`[Redis] SET ${key} started (TTL ${ttlSeconds}s).`);
  try {
    await redis.set(key, JSON.stringify(value), { EX: ttlSeconds });
    log(`[Redis] SET ${key} completed.`);
  } catch (error) {
    // A failed cache write should not fail an otherwise successful API request.
    log(`[Redis] SET ${key} failed: ${error.message}`);
  }
}

async function getRaw(key) {
  return redis.get(key);
}

async function deleteRawIfMatch(key, value) {
  return redis.eval(deleteRawIfMatchScript, {
    keys: [key],
    arguments: [value],
  });
}

async function setRawWithTtl(key, value, ttlMs) {
  return redis.set(key, value, { PX: ttlMs });
}

async function acquireLock(key, token, ttlMs) {
  return redis.set(key, token, { NX: true, PX: ttlMs });
}

async function releaseLockIfOwned(key, token) {
  return redis.eval(releaseLockScript, {
    keys: [key],
    arguments: [token],
  });
}

async function invalidateNotesCache(noteIds = [], log = console.log) {
  const keys = [
    "notes:active",
    "notes:trash",
    ...noteIds.map((id) => `notes:item:${id}`),
  ];

  log(`[Redis] DEL started for ${keys.join(", ")}.`);
  try {
    const deletedCount = await redis.del(keys);
    log(`[Redis] DEL completed; removed ${deletedCount} key(s).`);
  } catch (error) {
    // The TTL limits how long stale data can remain if invalidation fails.
    log(`[Redis] DEL failed: ${error.message}`);
  }
}

async function invalidateEmployeeCaches(
  employeeIds = [],
  departments = [],
  log = console.log,
  versionUpdates = [],
) {
  for (const { id, version } of versionUpdates) {
    await advanceEmployeeCacheVersion(id, version, log);
  }

  try {
    await invalidateEmployeeRedisKeys(employeeIds, departments, log);
  } catch (error) {
    // Redis is a cache; a failed invalidation must not undo a committed database change.
    log(`[Redis] Employee cache invalidation failed: ${error.message}`);
  }
}

async function invalidateEmployeeRedisKeys(
  employeeIds = [],
  departments = [],
  log = console.log,
) {
  const departmentKeys = departments
    .filter((department) => typeof department === "string" && department.trim())
    .map(
      (department) =>
        `employees:department:v2:${encodeURIComponent(department.trim().toLowerCase())}`,
    );
  const keys = [
    "employees:all:v2",
    "employees:dashboard:summary",
    ...employeeIds.map((id) => `employees:item:${id}`),
    ...departmentKeys,
  ];
  const uniqueKeys = [...new Set(keys)];

  log(`[Redis] DEL started for ${uniqueKeys.join(", ")}.`);
  const deletedCount = await redis.del(uniqueKeys);
  log(`[Redis] DEL completed; removed ${deletedCount} key(s).`);
}

const publishEmployeeScript = `
local current = tonumber(redis.call('GET', KEYS[1]) or '-1')
local candidate = tonumber(ARGV[1])

if candidate < current then
  return 0
end

if candidate > current then
  redis.call('SET', KEYS[1], candidate)
end

redis.call('SET', KEYS[2], ARGV[2], 'EX', ARGV[3])
return 1
`;

const readVersionedEmployeeScript = `
local version = redis.call('GET', KEYS[1])
if not version then
  return {false, false}
end

local value = redis.call('GET', 'employee:' .. ARGV[1] .. ':v:' .. version)
return {version, value or false}
`;

const advanceEmployeeCacheVersionScript = `
local current = tonumber(redis.call('GET', KEYS[1]) or '-1')
local candidate = tonumber(ARGV[1])

if candidate > current then
  redis.call('SET', KEYS[1], candidate)
  return 1
end

return 0
`;

async function getVersionedEmployee(employeeId, log = console.log) {
  const fenceKey = `employee:${employeeId}:cache-version`;
  log(`[Redis] Read employee ${employeeId} versioned cache started.`);
  try {
    const [version, value] = await redis.eval(readVersionedEmployeeScript, {
      keys: [fenceKey],
      arguments: [String(employeeId)],
    });

    if (!version || !value) {
      log(`[Redis] Read employee ${employeeId} versioned cache: miss.`);
      return null;
    }

    const employee = JSON.parse(value);
    if (Number(version) !== employee.version) {
      log(
        `[Redis] Employee ${employeeId} cache version did not match its fence.`,
      );
      return null;
    }

    log(`[Redis] Read employee ${employeeId} version ${version}: hit.`);
    return employee;
  } catch (error) {
    log(
      `[Redis] Read employee ${employeeId} versioned cache failed: ${error.message}`,
    );
    return null;
  }
}

async function publishEmployeeIfNewer(employee, log = console.log) {
  const fenceKey = `employee:${employee.id}:cache-version`;
  const valueKey = `employee:${employee.id}:v:${employee.version}`;

  log(
    `[Redis] Publish employee ${employee.id} version ${employee.version} started.`,
  );
  try {
    const published = await redis.eval(publishEmployeeScript, {
      keys: [fenceKey, valueKey],
      arguments: [String(employee.version), JSON.stringify(employee), "60"],
    });

    if (published === 1) {
      log(
        `[Redis] Published employee ${employee.id} version ${employee.version}.`,
      );
      return "published";
    }
    log(
      `[Redis] Rejected stale employee ${employee.id} version ${employee.version}.`,
    );
    return "stale";
  } catch (error) {
    log(`[Redis] Employee publish failed: ${error.message}`);
    return "unavailable";
  }
}

async function advanceEmployeeCacheVersion(
  employeeId,
  version,
  log = console.log,
) {
  const fenceKey = `employee:${employeeId}:cache-version`;
  log(
    `[Redis] Advance employee ${employeeId} cache-version fence to ${version} started.`,
  );
  try {
    const advanced = await redis.eval(advanceEmployeeCacheVersionScript, {
      keys: [fenceKey],
      arguments: [String(version)],
    });
    log(
      advanced === 1
        ? `[Redis] Employee ${employeeId} cache-version fence advanced to ${version}.`
        : `[Redis] Employee ${employeeId} cache-version fence is already at least ${version}.`,
    );
    return advanced === 1;
  } catch (error) {
    log(
      `[Redis] Employee ${employeeId} cache-version fence update failed: ${error.message}`,
    );
    return false;
  }
}

async function advanceEmployeeCacheVersionStrict(
  employeeId,
  version,
  log = console.log,
) {
  const fenceKey = `employee:${employeeId}:cache-version`;
  log(
    `[Redis] Advance employee ${employeeId} cache-version fence to ${version} started.`,
  );
  const advanced = await redis.eval(advanceEmployeeCacheVersionScript, {
    keys: [fenceKey],
    arguments: [String(version)],
  });
  log(
    advanced === 1
      ? `[Redis] Employee ${employeeId} cache-version fence advanced to ${version}.`
      : `[Redis] Employee ${employeeId} cache-version fence is already at least ${version}.`,
  );
  return advanced === 1;
}

async function publishEmployeeInvalidationStrict(event, log = console.log) {
  log(
    `[Redis Pub/Sub] Publishing ${event.type} for employee ${event.employeeId}.`,
  );
  const subscriberCount = await redis.publish(
    EMPLOYEE_INVALIDATION_CHANNEL,
    JSON.stringify(event),
  );
  log(
    `[Redis Pub/Sub] Published ${event.type} for employee ${event.employeeId} to ${subscriberCount} subscriber(s).`,
  );
  return subscriberCount;
}

module.exports = {
  connectRedis,
  disconnectRedis,
  getJson,
  setJson,
  getRaw,
  deleteRawIfMatch,
  setRawWithTtl,
  acquireLock,
  releaseLockIfOwned,
  invalidateNotesCache,
  invalidateEmployeeCaches,
  invalidateEmployeeRedisKeys,
  getVersionedEmployee,
  publishEmployeeIfNewer,
  advanceEmployeeCacheVersionStrict,
  publishEmployeeInvalidationStrict,
};
