# PulseQueue

**Distributed background job queue, retry orchestrator, and observability platform** built with TypeScript, Redis, PostgreSQL, and Next.js.

## Architecture

```mermaid
flowchart LR
  Client["Producer / Cron"] -->|Enqueue + Idempotency Key| Broker["RedisQueueBroker"]
  Broker -->|Immediate| Stream["Redis Streams (XGROUP)"]
  Broker -->|Delayed / Retry| ZSet["Redis Sorted Set + Lua Promotion"]
  Stream --> Worker["PulseWorker Pool (Concurrency + Heartbeats)"]
  Worker -->|Retries Exhausted| DLQ["Dead-Letter Queue + Postgres Ledger"]
```

## Implemented (Milestones 1–2)

- **Core Domain & Jitter Backoff (`packages/core/src/backoff.ts`):** Bounded exponential backoff with full jitter and retry-budget enforcement.
- **Redis Queue Broker (`packages/core/src/broker.ts`):** Consumer-group delivery via Redis Streams, atomic Lua script promotion for delayed/retry jobs in Redis Sorted Sets, worker heartbeats, and DLQ inspection.
- **Worker Runtime (`packages/core/src/worker.ts`):** Concurrency-bounded handler execution, automatic retry scheduling, and graceful `stop()` draining.
- **PostgreSQL Schema (`migrations/001_initial_schema.sql`):** Indexed job ledger, execution attempt history, and worker heartbeats.
- **Automated Verification:** Unit + live Redis integration tests (`node:test`) running in GitHub Actions CI with a Redis 7 service container.

## Upcoming Milestones

- **M3:** HTTP Control Plane & Server-Sent Events (SSE) live stream
- **M4:** Next.js observability dashboard with one-click DLQ replay
- **M5:** Cron workflows, throughput benchmarks, and Docker Compose stack

## Local Development

```bash
npm install
npm run typecheck
npm test   # requires local Redis at redis://127.0.0.1:6379
```
