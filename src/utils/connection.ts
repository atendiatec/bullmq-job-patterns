import IORedis from "ioredis";

const REDIS_URL = process.env.REDIS_URL || "redis://localhost:6379";

/**
 * Creates a Redis connection with automatic reconnect.
 * Shared by all queues and workers in this project.
 */
export function createConnection(): IORedis {
  const connection = new IORedis(REDIS_URL, {
    maxRetriesPerRequest: null, // Required by BullMQ
    enableReadyCheck: true,
    retryStrategy(times: number) {
      const delay = Math.min(times * 200, 5_000);
      console.log(`[redis] reconnecting in ${delay}ms (attempt ${times})`);
      return delay;
    },
  });

  connection.on("connect", () => {
    console.log("[redis] connected");
  });

  connection.on("error", (err) => {
    console.error("[redis] connection error:", err.message);
  });

  return connection;
}
