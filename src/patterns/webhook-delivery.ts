import { Queue, Worker, type Job } from "bullmq";
import { createHmac } from "node:crypto";
import { createConnection } from "../utils/connection.js";
import { logger } from "../utils/logger.js";

// ---------------------------------------------------------------------------
// Pattern: Reliable Webhook Delivery
// ---------------------------------------------------------------------------

const connection = createConnection();
const QUEUE_NAME = "webhook-delivery";
const DLQ_NAME = "webhook-delivery-dlq";
const MAX_RETRIES = 8;
const DELIVERY_TIMEOUT_MS = 10_000;

// ---- Types ----------------------------------------------------------------

interface WebhookPayload {
  url: string;
  event: string;
  body: Record<string, unknown>;
  secret: string;
}

// ---- HMAC signature -------------------------------------------------------

function signPayload(body: string, secret: string): string {
  return createHmac("sha256", secret).update(body).digest("hex");
}

// ---- HTTP delivery --------------------------------------------------------

async function deliverWebhook(payload: WebhookPayload): Promise<void> {
  const bodyStr = JSON.stringify(payload.body);
  const signature = signPayload(bodyStr, payload.secret);

  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), DELIVERY_TIMEOUT_MS);

  try {
    const response = await fetch(payload.url, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "X-Webhook-Event": payload.event,
        "X-Webhook-Signature": "sha256=" + signature,
      },
      body: bodyStr,
      signal: controller.signal,
    });

    if (!response.ok) {
      throw new Error("HTTP " + response.status + ": " + response.statusText);
    }

    logger.info("webhook delivered", { url: payload.url, event: payload.event });
  } finally {
    clearTimeout(timeout);
  }
}

// ---- Queues ---------------------------------------------------------------

const queue = new Queue(QUEUE_NAME, { connection });
const dlq = new Queue(DLQ_NAME, { connection });

// ---- Worker ---------------------------------------------------------------

const worker = new Worker(
  QUEUE_NAME,
  async (job: Job<WebhookPayload>) => {
    await deliverWebhook(job.data);
  },
  { connection },
);

worker.on("completed", (job) => {
  logger.info("delivery confirmed", { jobId: job.id });
});

worker.on("failed", async (job, err) => {
  if (!job) return;

  logger.warn("delivery failed", {
    jobId: job.id,
    attempt: job.attemptsMade,
    error: err.message,
  });

  if (job.attemptsMade >= MAX_RETRIES) {
    logger.error("webhook exhausted retries, moving to DLQ", {
      jobId: job.id,
      url: job.data.url,
    });
    await dlq.add("dead-letter", {
      originalJobId: job.id,
      payload: job.data,
      error: err.message,
      failedAt: new Date().toISOString(),
    });
  }
});

// ---- Demo: enqueue a webhook ----------------------------------------------

async function main() {
  await queue.add(
    "order.completed",
    {
      url: "https://httpbin.org/post",
      event: "order.completed",
      body: { orderId: "abc-123", total: 99.9 },
      secret: "whsec_demo_secret_replace_me",
    },
    {
      attempts: MAX_RETRIES,
      backoff: { type: "exponential", delay: 2_000 },
    },
  );

  logger.info("webhook enqueued");
}

main().catch(console.error);
