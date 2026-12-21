const { randomUUID } = require("node:crypto");
const {
  getRaw,
  deleteRawIfMatch,
  setRawWithTtl,
  acquireLock,
  releaseLockIfOwned,
} = require("../config/redis");

function readDuration(name, fallback, allowZero = false) {
  const raw = process.env[name];
  if (raw === undefined || raw === "") {
    return fallback;
  }

  const value = Number(raw);
  if (!Number.isSafeInteger(value) || (allowZero ? value < 0 : value <= 0)) {
    throw new Error(
      `${name} must be a ${allowZero ? "non-negative" : "positive"} integer`,
    );
  }
  return value;
}

const dashboardCacheConfig = Object.freeze({
  freshTtlMs: readDuration("DASHBOARD_CACHE_FRESH_TTL_MS", 60_000),
  staleGraceMs: readDuration("DASHBOARD_CACHE_STALE_GRACE_MS", 120_000),
  hardTtlJitterMs: readDuration("DASHBOARD_CACHE_TTL_JITTER_MS", 20_000, true),
  lockTtlMs: readDuration("DASHBOARD_CACHE_LOCK_TTL_MS", 30_000),
  lockWaitMs: readDuration("DASHBOARD_CACHE_LOCK_WAIT_MS", 5_000),
  lockPollMs: readDuration("DASHBOARD_CACHE_LOCK_POLL_MS", 100),
});

const inFlightRegenerations = new Map();

class DashboardCacheError extends Error {
  constructor(message, cause) {
    super(message);
    this.name = "DashboardCacheError";
    this.statusCode = 503;
    if (cause) {
      this.cause = cause;
    }
  }
}

function coalesceByKey(key, operation) {
  const existing = inFlightRegenerations.get(key);
  if (existing) {
    return existing;
  }

  const promise = Promise.resolve().then(operation);
  inFlightRegenerations.set(key, promise);
  const cleanup = () => {
    if (inFlightRegenerations.get(key) === promise) {
      inFlightRegenerations.delete(key);
    }
  };
  promise.then(cleanup, cleanup);
  return promise;
}

async function readDashboardEntry(cacheKey, log, cleanupRetries = 1) {
  log(`[Dashboard cache] GET ${cacheKey} started.`);
  let serialized;
  try {
    serialized = await getRaw(cacheKey);
  } catch (error) {
    log(`[Dashboard cache] GET ${cacheKey} failed: ${error.message}`);
    throw new DashboardCacheError("Dashboard cache is unavailable", error);
  }

  if (serialized === null) {
    log(`[Dashboard cache] GET ${cacheKey}: miss.`);
    return null;
  }

  let entry;
  try {
    entry = JSON.parse(serialized);
    if (
      !entry ||
      typeof entry !== "object" ||
      !Number.isFinite(entry.freshUntil) ||
      !Object.prototype.hasOwnProperty.call(entry, "data")
    ) {
      throw new Error("Cached dashboard entry has an invalid shape");
    }
  } catch (error) {
    log(
      `[Dashboard cache] Invalid value for ${cacheKey}; removing the unchanged legacy/corrupt entry: ${error.message}`,
    );
    try {
      const deleted = await deleteRawIfMatch(cacheKey, serialized);
      if (deleted === 1) {
        return null;
      }

      log(
        `[Dashboard cache] ${cacheKey} changed during cleanup; rereading it.`,
      );
      if (cleanupRetries > 0) {
        return readDashboardEntry(cacheKey, log, cleanupRetries - 1);
      }
      throw new DashboardCacheError(
        `Dashboard cache entry ${cacheKey} changed repeatedly during cleanup`,
      );
    } catch (deleteError) {
      log(
        `[Dashboard cache] Could not remove invalid value for ${cacheKey}: ${deleteError.message}`,
      );
      throw new DashboardCacheError(
        "Dashboard cache contains an invalid entry",
        deleteError,
      );
    }
  }

  return entry;
}

function isFresh(entry) {
  return entry !== null && Date.now() < entry.freshUntil;
}

function wait(milliseconds) {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}

async function regenerateDashboard(cacheKey, loadDashboard, log) {
  const lockKey = `lock:${cacheKey}`;
  const token = randomUUID();
  const deadline = Date.now() + dashboardCacheConfig.lockWaitMs;
  let ownsLock = false;

  try {
    while (Date.now() <= deadline) {
      let result;
      try {
        result = await acquireLock(
          lockKey,
          token,
          dashboardCacheConfig.lockTtlMs,
        );
      } catch (error) {
        log(`[Dashboard lock] Acquire ${lockKey} failed: ${error.message}`);
        throw new DashboardCacheError(
          "Could not coordinate dashboard cache refresh",
          error,
        );
      }

      if (result === "OK") {
        ownsLock = true;
        log(`[Dashboard lock] Acquired ${lockKey}.`);
        break;
      }

      log(`[Dashboard lock] ${lockKey} is owned by another request; waiting.`);
      const currentEntry = await readDashboardEntry(cacheKey, log);
      if (isFresh(currentEntry)) {
        log(`[Dashboard lock] Another request refreshed ${cacheKey}.`);
        return currentEntry.data;
      }

      const remaining = deadline - Date.now();
      if (remaining > 0) {
        await wait(Math.min(dashboardCacheConfig.lockPollMs, remaining));
      }
    }

    if (!ownsLock) {
      throw new DashboardCacheError(
        `Timed out waiting for dashboard cache lock ${lockKey}`,
      );
    }

    const entryAfterLock = await readDashboardEntry(cacheKey, log);
    if (isFresh(entryAfterLock)) {
      log(
        `[Dashboard cache] Double-check found a fresh value for ${cacheKey}.`,
      );
      return entryAfterLock.data;
    }

    log("[Dashboard database] Dashboard aggregation started.");
    const data = await loadDashboard();
    log("[Dashboard database] Dashboard aggregation completed.");

    const freshUntil = Date.now() + dashboardCacheConfig.freshTtlMs;
    const jitter = Math.floor(
      Math.random() * (dashboardCacheConfig.hardTtlJitterMs + 1),
    );
    const physicalTtlMs =
      dashboardCacheConfig.freshTtlMs +
      dashboardCacheConfig.staleGraceMs +
      jitter;
    const cacheValue = JSON.stringify({ data, freshUntil });

    log(
      `[Dashboard cache] SET ${cacheKey} started (physical TTL ${physicalTtlMs}ms).`,
    );
    try {
      await setRawWithTtl(cacheKey, cacheValue, physicalTtlMs);
    } catch (error) {
      log(`[Dashboard cache] SET ${cacheKey} failed: ${error.message}`);
      throw new DashboardCacheError("Could not cache dashboard result", error);
    }
    log(`[Dashboard cache] SET ${cacheKey} completed.`);
    return data;
  } finally {
    if (ownsLock) {
      try {
        const released = await releaseLockIfOwned(lockKey, token);
        log(
          released === 1
            ? `[Dashboard lock] Released ${lockKey}.`
            : `[Dashboard lock] Did not release ${lockKey}; this request no longer owns it.`,
        );
      } catch (error) {
        log(
          `[Dashboard lock] Release ${lockKey} failed; it will expire by TTL: ${error.message}`,
        );
      }
    }
  }
}

function getDashboardData(cacheKey, loadDashboard, log = console.log) {
  return readDashboardEntry(cacheKey, log).then((entry) => {
    if (isFresh(entry)) {
      log(`[Dashboard cache] ${cacheKey}: fresh hit.`);
      return entry.data;
    }

    if (entry !== null) {
      log(`[Dashboard cache] ${cacheKey}: stale hit; returning stale data.`);
      const refresh = coalesceByKey(cacheKey, () =>
        regenerateDashboard(cacheKey, loadDashboard, log),
      );
      refresh.catch((error) => {
        log(`[Dashboard cache] Background refresh failed: ${error.message}`);
      });
      return entry.data;
    }

    return coalesceByKey(cacheKey, () =>
      regenerateDashboard(cacheKey, loadDashboard, log),
    );
  });
}

module.exports = {
  dashboardCacheConfig,
  getDashboardData,
};
