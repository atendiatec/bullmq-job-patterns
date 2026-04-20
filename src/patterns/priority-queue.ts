import { Queue, Worker, type Job } from "bullmq";
import { createConnection } from "../utils/connection.js";
import { logger } from "../utils/logger.js";

// ---------------------------------------------------------------------------
// Pattern: Priority-Based Processing
// ---------------------------------------------------------------------------

const connection = createConnection();
const QUEUE_NAME = "priority-queue";

// Priority levels (lower number = higher priority in BullMQ)
const Priority = {
  HIGH: 1,
  MEDIUM: 5,
  LOW: 10,
} as const;

type PriorityLevel = keyof typeof Priority;

interface PriorityJobData {
  task: string;
  priority: PriorityLevel;
  payload: Record<string, unknown>;
}

// ---- Queue ----------------------------------------------------------------

const queue = new Queue(QUEUE_NAME, { connection });

// ---- Worker ---------------------------------------------------------------

const worker = new Worker(
  QUEUE_NAME,
  async (job: Job<PriorityJobData>) => {
    logger.info("processing", {
      jobId: job.id,
      task: job.data.task,
      priority: job.data.priority,
    });

    // Simulate variable work duration
    const duration = job.data.priority === "HIGH" ? 100 : 300;
    await new Promise((resolve) => setTimeout(resolve, duration));

    logger.info("done", { jobId: job.id, priority: job.data.priority });
    return { ok: true };
  },
  { connection },
);

worker.on("completed", (job) => {
  logger.info("completed", {
    jobId: job.id,
    priority: job.data.priority,
  });
});

worker.on("failed", (job, err) => {
  logger.error("failed", { jobId: job?.id, error: err.message });
});

// ---- Demo: enqueue jobs with mixed priorities -----------------------------

async function main() {
  // Low-priority background work
  await queue.add(
    "report-generation",
    { task: "report-generation", priority: "LOW", payload: { reportId: "r-001" } },
    { priority: Priority.LOW },
  );

  // Medium-priority
  await queue.add(
    "send-notification",
    { task: "send-notification", priority: "MEDIUM", payload: { userId: "u-42" } },
    { priority: Priority.MEDIUM },
  );

  // High-priority -- processed first
  await queue.add(
    "process-payment",
    { task: "process-payment", priority: "HIGH", payload: { orderId: "o-789" } },
    { priority: Priority.HIGH },
  );

  // Another low-priority
  await queue.add(
    "cleanup-temp-files",
    { task: "cleanup-temp-files", priority: "LOW", payload: {} },
    { priority: Priority.LOW },
  );

  logger.info("enqueued 4 jobs with mixed priorities");
}

main().catch(console.error);
