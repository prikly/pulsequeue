# PulseQueue

**Distributed background job queue, retry orchestrator, and observability platform** built with TypeScript, Redis, PostgreSQL, and Next.js.

## Architecture

```mermaid
flowchart LR
  Client["Producer / REST API"] -->|POST /api/v1/jobs| Broker["RedisQueueBroker"]
  Broker -->|Immediate| Stream["Redis Streams (XGROUP)"]
  Broker -->|Delayed / Retry| ZSet["Redis Sorted Set + Lua Promotion"]
  Stream --> Worker["PulseWorker Pool (Concurrency + Heartbeats)"]
  Worker -->|Retries Exhausted| DLQ["Dead-Letter Queue + Postgres Ledger"]
  DLQ -->|POST /dlq/:id/replay| Stream
  Broker -->|PulseEventBus| SSE["GET /api/v1/events/stream (SSE)"]
```

## Implemented (Milestones 1–3)

- **Core Domain & Jitter Backoff (`packages/core/src/backoff.ts`):** Bounded exponential backoff with full jitter and retry-budget enforcement.
- **Redis Queue Broker (`packages/core/src/broker.ts`):** Consumer-group delivery via Redis Streams, atomic Lua promotion for delayed/retry jobs, queue stats, worker heartbeats, and DLQ inspection/replay.
- **Worker Runtime (`packages/core/src/worker.ts`):** Concurrency-bounded handler execution, automatic retry scheduling, and graceful `stop()` draining.
- **HTTP Control Plane & SSE (`packages/core/src/server.ts`, `events.ts`):** `/health`, `POST /api/v1/jobs`, `GET /api/v1/queues/:queue/stats`, `GET /api/v1/queues/:queue/dlq`, `POST /api/v1/queues/:queue/dlq/:id/replay`, `GET /api/v1/workers`, and `GET /api/v1/events/stream`.
- **PostgreSQL Schema (`migrations/001_initial_schema.sql`):** Indexed job ledger, execution attempt history, and worker heartbeats.
- **Automated Verification:** Unit + live Redis + HTTP/SSE integration tests (`node:test`) running in GitHub Actions CI.

## Upcoming Milestones

- **M4:** Next.js observability dashboard with live SSE feed and one-click DLQ replay
- **M5:** Cron workflows, throughput benchmarks, and Docker Compose stack

## Local Development

```bash
npm install
npm run typecheck
npm test   # requires local Redis at redis://127.0.0.1:6379
```
