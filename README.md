# PulseQueue

**Distributed background job queue, retry orchestrator, and observability platform** built with TypeScript, Redis, PostgreSQL, and Next.js.

## Architecture

```mermaid
flowchart LR
  Client["Producer / Cron"] -->|Enqueue + Idempotency Key| API["Control Plane API"]
  API -->|Persist State| PG[(PostgreSQL Ledger)]
  API -->|Ready / Delayed Stream| Redis[(Redis Streams + ZSET)]
  Redis --> Worker["Worker Pool (Heartbeats + Concurrency)"]
  Worker -->|Success / Retry / DLQ| PG
  API -->|SSE Telemetry| UI["Observability Console"]
```

## Implemented (Milestone 1)

- **Core Domain Contracts (`packages/core/src/types.ts`):** Strict types for job lifecycle states (`pending`, `delayed`, `active`, `completed`, `failed`, `dead_letter`), retry policies, worker heartbeats, and queue metrics.
- **Retry & Full-Jitter Backoff Engine (`packages/core/src/backoff.ts`):** Bounded exponential backoff with full jitter to prevent retry storms when downstream dependencies recover.
- **PostgreSQL Persistence Schema (`migrations/001_initial_schema.sql`):** Indexed job dispatch table with idempotency uniqueness constraints, execution attempt logs, and worker heartbeat tracking.
- **Automated Verification:** `node:test` unit suite + GitHub Actions CI (`typecheck`, `build`, `test`).

## Upcoming Milestones

- **M2:** Redis Streams + Sorted Set delayed-job broker and graceful worker runtime
- **M3:** HTTP Control Plane & Server-Sent Events (SSE) live stream
- **M4:** Next.js observability dashboard with one-click DLQ replay
- **M5:** Cron workflows, throughput benchmarks, and Docker Compose stack

## Local Development

```bash
npm install
npm run typecheck
npm test
```
