import { Queue, Worker, type Job } from "bullmq";
import { createConnection } from "../utils/connection.js";
import { logger } from "../utils/logger.js";

// ---------------------------------------------------------------------------
// Pattern: Periodic Sweep / Cleanup (Repeatable Job)
// ---------------------------------------------------------------------------

const connection = createConnection();
const QUEUE_NAME = "scheduled-sweep";

// ---- Simulated data store -------------------------------------------------

interface Record {
  id: string;
  status: "active" | "stale";
  updatedAt: number;
}

const dataStore: Record[] = [
  { id: "r1", status: "stale", updatedAt: Date.now() - 3_600_000 },
  { id: "r2", status: "active", updatedAt: Date.now() },
  { id: "r3", status: "stale", updatedAt: Date.now() - 7_200_000 },
  { id: "r4", status: "stale", updatedAt: Date.now() - 1_800_000 },
];

// ---- Sweep logic ----------------------------------------------------------

const STALE_THRESHOLD_MS = 60 * 60 * 1_000; // 1 hour
const BATCH_SIZE = 100;

/**
 * Idempotent sweep: find stale records and mark them as cleaned.
 * Running twice with no new stale records produces no side effects.
 */
async function sweepStaleRecords(): Promise<number> {
  const now = Date.now();
  let processed = 0;

  for (const record of dataStore.slice(0, BATCH_SIZE)) {
    if (record.status === "stale" && now - record.updatedAt > STALE_THRESHOLD_MS) {
      logger.info("cleaning stale record", { recordId: record.id });
      record.status = "active";
      record.updatedAt = now;
      processed++;
    }
  }

  return processed;
}

// ---- Queue & Worker -------------------------------------------------------

const queue = new Queue(QUEUE_NAME, { connection });

const worker = new Worker(
  QUEUE_NAME,
  async (_job: Job) => {
    logger.info("sweep started");
    const count = await sweepStaleRecords();
    logger.info("sweep finished", { processedCount: count });
    return { processed: count };
  },
  { connection },
);

worker.on("completed", (job, result) => {
  logger.info("sweep completed", { jobId: job.id, result });
});

worker.on("failed", (job, err) => {
  logger.error("sweep failed", { jobId: job?.id, error: err.message });
});

// ---- Schedule the repeatable job ------------------------------------------

async function main() {
  // Remove previous repeatable config (idempotent setup)
  const existing = await queue.getRepeatableJobs();
  for (const rj of existing) {
    await queue.removeRepeatableByKey(rj.key);
  }

  // Run every 5 minutes
  await queue.add(
    "sweep",
    {},
    {
      repeat: { every: 5 * 60 * 1_000 },
    },
  );

  logger.info("scheduled sweep every 5 minutes");
}

main().catch(console.error);
