# PulseQueue

**Distributed background job queue, cron workflow orchestrator, and observability platform** built with TypeScript, Redis, PostgreSQL, and React.

## Architecture

```mermaid
flowchart LR
  UI["React Observability Console (apps/web)"] -->|REST + SSE| API["HTTP Control Plane (server.ts)"]
  Cron["CronScheduler (Idempotent Minute Buckets)"] -->|Enqueue| Broker["RedisQueueBroker"]
  API -->|POST /api/v1/jobs| Broker
  Broker -->|Immediate| Stream["Redis Streams (XGROUP)"]
  Broker -->|Delayed / Retry| ZSet["Redis Sorted Set + Lua Promotion"]
  Stream --> Worker["PulseWorker Pool (Concurrency + Heartbeats)"]
  Worker -->|Retries Exhausted| DLQ["Dead-Letter Queue + Postgres Ledger"]
  DLQ -->|One-Click Replay| Stream
```

## Features

- **Core Domain & Full-Jitter Backoff (`packages/core/src/backoff.ts`):** Bounded exponential backoff with full jitter preventing retry storms.
- **Redis Streams Broker & Idempotency (`packages/core/src/broker.ts`):** Consumer-group delivery, atomic Lua delayed/retry ZSET promoter, `SET NX EX` idempotency deduplication, worker heartbeats, and DLQ replay.
- **Cron Scheduler (`packages/core/src/cron.ts`):** 5-field UTC cron expression engine dispatching minute-bucketed idempotent jobs safely across multi-replica deployments.
- **HTTP Control Plane & SSE (`packages/core/src/server.ts`, `events.ts`):** REST API (`/health`, `/api/v1/jobs`, `/stats`, `/dlq`, `/replay`, `/workers`), `/api/v1/events/stream` SSE, CORS, and built-in dashboard serving.
- **Observability Console (`apps/web/`):** React + TypeScript dashboard with live SSE feed, queue depth KPIs, worker cards, job dispatch form, and one-click DLQ replay.
- **Docker & PostgreSQL Schema (`docker-compose.yml`, `migrations/001_initial_schema.sql`):** Full multi-container setup (`redis`, `postgres`, `pulsequeue`).

## Benchmark & Verification

Measured locally on Apple Silicon + Redis 7 (`npm run bench`, 500 jobs):
- **Enqueue throughput:** `~23,434` jobs/sec (`21 ms`)
- **Worker drain throughput (concurrency=16):** `~12,158` jobs/sec (`41 ms`)
- **Test suite:** `10/10` unit, cron/idempotency, Redis broker, and HTTP/SSE integration tests passing in CI.

## Quick Start

```bash
# Run with Docker Compose
docker compose up --build

# Or run locally (requires Redis on 127.0.0.1:6379)
npm install && npm --prefix apps/web install
npm run web:build
npm test
npm run bench
npm start   # http://127.0.0.1:4100
```
