# PulseQueue

**Distributed background job queue, retry orchestrator, and observability platform** built with TypeScript, Redis, PostgreSQL, and React.

## Architecture

```mermaid
flowchart LR
  UI["React Observability Console (apps/web)"] -->|REST + SSE| API["HTTP Control Plane (server.ts)"]
  API -->|POST /api/v1/jobs| Broker["RedisQueueBroker"]
  Broker -->|Immediate| Stream["Redis Streams (XGROUP)"]
  Broker -->|Delayed / Retry| ZSet["Redis Sorted Set + Lua Promotion"]
  Stream --> Worker["PulseWorker Pool (Concurrency + Heartbeats)"]
  Worker -->|Retries Exhausted| DLQ["Dead-Letter Queue + Postgres Ledger"]
  DLQ -->|One-Click Replay| Stream
```

## Implemented (Milestones 1–4)

- **Core Domain & Jitter Backoff (`packages/core/src/backoff.ts`):** Bounded exponential backoff with full jitter and retry-budget enforcement.
- **Redis Queue Broker & Worker Runtime (`broker.ts`, `worker.ts`):** Consumer-group delivery via Redis Streams, atomic Lua promotion for delayed/retry jobs, worker heartbeats, concurrency caps, and graceful draining.
- **HTTP Control Plane & SSE (`server.ts`, `events.ts`):** `/health`, `/api/v1/jobs`, `/api/v1/queues/:queue/stats`, `/dlq`, `/dlq/:id/replay`, `/api/v1/workers`, `/api/v1/events/stream`, CORS, and built-in static dashboard serving.
- **Observability Dashboard (`apps/web/`):** React + TypeScript console with live SSE event log, queue depth KPIs, job dispatch form, active worker cards, and one-click DLQ replay.
- **Automated Verification:** Core unit + live Redis/HTTP/SSE tests (`node:test`) and React/Vite build verification in GitHub Actions CI.

## Upcoming Milestone (M5)

- Cron workflows, throughput benchmark (`scripts/bench.ts`), and Docker Compose stack.

## Local Development

```bash
npm install
npm --prefix apps/web install
npm run typecheck
npm run web:build
npm test   # requires local Redis at redis://127.0.0.1:6379
```
