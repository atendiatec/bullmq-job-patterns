import { Queue, Worker, type Job } from "bullmq";
import { createConnection } from "../utils/connection.js";
import { logger } from "../utils/logger.js";

// ---------------------------------------------------------------------------
// Pattern: Rate-Limited Worker
// ---------------------------------------------------------------------------

const connection = createConnection();
const QUEUE_NAME = "rate-limited";

// Rate limit: max 10 jobs per 60 seconds
const RATE_LIMIT_MAX = 10;
const RATE_LIMIT_DURATION_MS = 60_000;

// ---- Queue ----------------------------------------------------------------

const queue = new Queue(QUEUE_NAME, { connection });

// ---- Worker ---------------------------------------------------------------

const worker = new Worker(
  QUEUE_NAME,
  async (job: Job) => {
    logger.info("processing", {
      jobId: job.id,
      payload: job.data,
    });

    // Simulate work
    await new Promise((resolve) => setTimeout(resolve, 200));

    logger.info("done", { jobId: job.id });
    return { processed: true };
  },
  {
    connection,
    limiter: {
      max: RATE_LIMIT_MAX,
      duration: RATE_LIMIT_DURATION_MS,
    },
  },
);

worker.on("completed", (job) => {
  logger.info("completed", { jobId: job.id });
});

worker.on("failed", (job, err) => {
  logger.error("failed", { jobId: job?.id, error: err.message });
});

// ---- Demo: enqueue a burst of jobs ----------------------------------------

async function main() {
  const jobs = Array.from({ length: 25 }, (_, i) => ({
    name: "api-call",
    data: { index: i, message: "request-" + i },
  }));

  await queue.addBulk(jobs);
  logger.info("enqueued 25 jobs (rate limit: 10/min)");
}

main().catch(console.error);
