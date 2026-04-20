import { Queue, Worker, type Job } from "bullmq";
import { createConnection } from "../utils/connection.js";
import { logger } from "../utils/logger.js";

// ---------------------------------------------------------------------------
// Pattern: Exponential Backoff Retry with Dead Letter Queue
// ---------------------------------------------------------------------------

const connection = createConnection();

const QUEUE_NAME = "retry-demo";
const DLQ_NAME = "retry-demo-dlq";
const MAX_RETRIES = 5;

// ---- Backoff strategy -----------------------------------------------------

/**
 * Exponential backoff with jitter.
 * delay = base * 2^attempt + random(0..jitter)
 */
function computeBackoff(attempt: number): number {
  const base = 1_000; // 1 second
  const jitter = Math.floor(Math.random() * 500);
  return base * Math.pow(2, attempt) + jitter;
}

// ---- Queues ---------------------------------------------------------------

const mainQueue = new Queue(QUEUE_NAME, { connection });
const dlq = new Queue(DLQ_NAME, { connection });

// ---- Worker ---------------------------------------------------------------

const worker = new Worker(
  QUEUE_NAME,
  async (job: Job) => {
    logger.info("processing job", { jobId: job.id, attempt: job.attemptsMade });

    // Simulate transient failure
    if (Math.random() < 0.7) {
      throw new Error("Simulated transient failure");
    }

    logger.info("job succeeded", { jobId: job.id });
    return { ok: true };
  },
  {
    connection,
    settings: {
      backoffStrategy: (attemptsMade: number) => computeBackoff(attemptsMade),
    },
  },
);

// ---- Event logging --------------------------------------------------------

worker.on("completed", (job) => {
  logger.info("completed", { jobId: job.id });
});

worker.on("failed", async (job, err) => {
  if (!job) return;

  logger.warn("attempt failed", {
    jobId: job.id,
    attempt: job.attemptsMade,
    error: err.message,
  });

  // Move to dead letter queue after max retries
  if (job.attemptsMade >= MAX_RETRIES) {
    logger.error("max retries reached, moving to DLQ", { jobId: job.id });
    await dlq.add("dead-letter", {
      originalJobId: job.id,
      payload: job.data,
      error: err.message,
      failedAt: new Date().toISOString(),
    });
  }
});

// ---- Demo: add a job ------------------------------------------------------

async function main() {
  await mainQueue.add(
    "example-task",
    { message: "hello" },
    {
      attempts: MAX_RETRIES,
      backoff: { type: "custom" },
    },
  );

  logger.info("job enqueued");
}

main().catch(console.error);
