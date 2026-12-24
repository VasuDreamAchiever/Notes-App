const IORedis = require("ioredis");

function createQueueConnection(connectionName) {
  const connection = new IORedis(
    process.env.REDIS_URL || "redis://127.0.0.1:6379",
    {
      connectionName,
      maxRetriesPerRequest: null,
    },
  );
  connection.on("error", (error) => {
    console.error(`[BullMQ Redis ${connectionName}]`, error);
  });
  return connection;
}

module.exports = {
  createQueueConnection,
};
