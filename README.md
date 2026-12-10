# BullMQ Job Patterns

> Production-tested patterns for job queues, workers, and scheduling with BullMQ

[![Node.js](https://img.shields.io/badge/Node.js-18%2B-339933?logo=node.js&logoColor=white)](https://nodejs.org/)
[![TypeScript](https://img.shields.io/badge/TypeScript-5.x-3178C6?logo=typescript&logoColor=white)](https://www.typescriptlang.org/)
[![BullMQ](https://img.shields.io/badge/BullMQ-5.x-E34F26?logo=redis&logoColor=white)](https://docs.bullmq.io/)
[![Redis](https://img.shields.io/badge/Redis-7.x-DC382D?logo=redis&logoColor=white)](https://redis.io/)

---

## Patterns

| Pattern | File | Description |
|---------|------|-------------|
| **Retry with Backoff** | [`retry-with-backoff.ts`](src/patterns/retry-with-backoff.ts) | Exponential backoff with jitter and dead letter queue |
| **Scheduled Sweep** | [`scheduled-sweep.ts`](src/patterns/scheduled-sweep.ts) | Repeatable job for periodic batch cleanup |
| **Webhook Delivery** | [`webhook-delivery.ts`](src/patterns/webhook-delivery.ts) | Reliable webhook dispatch with HMAC signing |
| **Rate-Limited Worker** | [`rate-limited-worker.ts`](src/patterns/rate-limited-worker.ts) | Process jobs within a rate limit window |
| **Priority Queue** | [`priority-queue.ts`](src/patterns/priority-queue.ts) | High/medium/low priority job processing |

## Quick Start

```bash
# Clone
git clone https://github.com/atendiatec/bullmq-job-patterns.git
cd bullmq-job-patterns

# Install
npm install

# Configure Redis
cp .env.example .env
# Edit .env with your Redis URL

# Run any pattern
npx tsx src/patterns/retry-with-backoff.ts
npx tsx src/patterns/scheduled-sweep.ts
npx tsx src/patterns/webhook-delivery.ts
npx tsx src/patterns/rate-limited-worker.ts
npx tsx src/patterns/priority-queue.ts
```

## Pattern Details

### Retry with Backoff

Implements exponential backoff with jitter for transient failures. Jobs that exhaust all retries are moved to a dead letter queue for manual inspection.

**When to use:**
- External API calls that may fail temporarily
- Network-dependent operations
- Any job where immediate retry would be wasteful

---

### Scheduled Sweep

A repeatable job that runs on a fixed interval to process batches of records matching specific criteria. Execution is idempotent -- running twice produces the same result.

**When to use:**
- Cleaning up stale or expired records
- Periodic data reconciliation
- Batch status updates on a schedule

---

### Webhook Delivery

Queues outbound webhook payloads and delivers them reliably with HMAC-SHA256 signatures, timeout handling, and exponential backoff on failure. Undeliverable webhooks land in a dead letter queue.

**When to use:**
- Notifying external systems of events
- Integrations that require signed payloads
- Any outbound HTTP notification that must be reliable

---

### Rate-Limited Worker

Processes jobs respecting a configurable rate limit (max N jobs per time window). Uses BullMQ's built-in rate limiter for accurate throttling.

**When to use:**
- Calling third-party APIs with rate limits
- Sending emails or SMS with provider quotas
- Any workload where throughput must be capped

---

### Priority Queue

Assigns priority levels (high, medium, low) to jobs so that higher-priority work is processed first. Uses BullMQ's native priority support.

**When to use:**
- Mixed workloads where some jobs are time-sensitive
- Multi-tier SLAs
- User-triggered vs. background work in the same queue

---

## Project Structure

```
src/
  patterns/
    retry-with-backoff.ts
    scheduled-sweep.ts
    webhook-delivery.ts
    rate-limited-worker.ts
    priority-queue.ts
  utils/
    connection.ts          # Redis connection with reconnect
    logger.ts              # Structured logger
```

## Requirements

- Node.js 18+
- Redis 7+
- TypeScript 5+

## Author

**Gabriel Tavares** — independent penetration tester and security researcher. Web, API and multi-tenant SaaS pentest: [gabrielsec.com](https://gabrielsec.com)

Related writeup (in Portuguese): [Idempotência em jobs assíncronos: 3 padrões + 1 armadilha](https://gabrielsec.com/writeups/bullmq-idempotency-jobs.html)

## License

MIT -- [AtendIA Tec](https://github.com/atendiatec) 2026
