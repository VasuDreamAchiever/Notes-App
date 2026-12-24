require("dotenv").config({
  path: require("path").join(__dirname, "..", ".env"),
});

const { pool, connectDB } = require("../config/db");

async function retryOutboxEvent(eventId) {
  if (!/^\d+$/.test(String(eventId || ""))) {
    throw new Error("Usage: npm run outbox:retry -- <eventId>");
  }

  await connectDB();
  const { rowCount } = await pool.query(
    `UPDATE outbox_events
     SET status = 'pending',
         attempts = 0,
         next_attempt_at = NOW(),
         locked_by = NULL,
         locked_until = NULL,
         last_error = NULL
     WHERE id = $1
       AND status = 'failed'`,
    [eventId],
  );
  if (rowCount !== 1) {
    throw new Error(`No failed outbox event exists with id ${eventId}`);
  }
  console.log(`[Outbox recovery] Event ${eventId} returned to pending.`);
}

retryOutboxEvent(process.argv[2])
  .catch((error) => {
    console.error("[Outbox recovery] Retry failed:", error);
    process.exitCode = 1;
  })
  .finally(async () => {
    try {
      await pool.end();
    } catch (error) {
      console.error("[Outbox recovery] PostgreSQL shutdown failed:", error);
      process.exitCode = 1;
    }
  });
