import { after, before, describe, it } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { Redis } from "ioredis";
import { Pool } from "pg";
import { RedisQueueBroker } from "../src/broker.js";
import { PulseEventBus } from "../src/events.js";
import { PulseMetrics } from "../src/metrics.js";
import { PostgresJobLedger } from "../src/pg-ledger.js";
import { createControlPlaneHandler } from "../src/server.js";

const REDIS_URL = process.env.REDIS_URL ?? "redis://127.0.0.1:6379";
const DATABASE_URL = process.env.DATABASE_URL ?? "postgresql://localhost:5432/postgres";

describe("PulseQueue Postgres job ledger & Prometheus metrics", () => {
  const schema = `pq_test_${randomUUID().replace(/-/g, "").slice(0, 10)}`;
  const prefix = `pqpg-${randomUUID().slice(0, 8)}`;
  const redis = new Redis(REDIS_URL);
  const adminPool = new Pool({ connectionString: DATABASE_URL });
  let pool: Pool;
  let ledger: PostgresJobLedger;

  before(async () => {
    await adminPool.query(`CREATE SCHEMA ${schema}`);
    const sep = DATABASE_URL.includes("?") ? "&" : "?";
    pool = new Pool({
      connectionString: `${DATABASE_URL}${sep}options=-c%20search_path%3D${schema}`,
    });
    const migrationSql = readFileSync(
      new URL("../../../../migrations/001_initial_schema.sql", import.meta.url),
      "utf8"
    );
    await pool.query(migrationSql);
    ledger = new PostgresJobLedger(pool);
  });

  after(async () => {
    const keys = await redis.keys(`${prefix}:*`);
    if (keys.length > 0) await redis.del(...keys);
    await redis.quit();
    if (pool) await pool.end();
    await adminPool.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
    await adminPool.end();
  });

  it("persists job attempts in PostgreSQL and exports Prometheus metrics", async () => {
    const eventBus = new PulseEventBus();
    const metrics = new PulseMetrics();
    metrics.attach(eventBus);

    const broker = new RedisQueueBroker({ redis, keyPrefix: prefix, eventBus });
    const server = createServer(createControlPlaneHandler({ broker, eventBus, metrics, ledger }));
    await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
    const port = (server.address() as AddressInfo).port;
    const baseUrl = `http://127.0.0.1:${port}`;

    try {
      const enqueueRes = await fetch(`${baseUrl}/api/v1/jobs`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ queue: "emails", name: "digest", payload: { batch: 7 } }),
      });
      assert.equal(enqueueRes.status, 201);
      const { job } = (await enqueueRes.json()) as { job: { id: string } };

      await ledger.recordAttempt({
        jobId: job.id,
        attemptNumber: 1,
        workerId: "worker-1",
        durationMs: 42,
        errorMessage: "temporary timeout",
      });
      await ledger.recordAttempt({
        jobId: job.id,
        attemptNumber: 2,
        workerId: "worker-1",
        durationMs: 18,
      });
      await ledger.updateStatus(job.id, "completed", 2);

      const attRes = await fetch(`${baseUrl}/api/v1/jobs/${job.id}/attempts`);
      assert.equal(attRes.status, 200);
      const attBody = (await attRes.json()) as { count: number; attempts: { attemptNumber: number }[] };
      assert.equal(attBody.count, 2);
      assert.equal(attBody.attempts[0].attemptNumber, 1);
      assert.equal(attBody.attempts[1].attemptNumber, 2);

      const promRes = await fetch(`${baseUrl}/metrics`);
      assert.equal(promRes.status, 200);
      const promText = await promRes.text();
      assert.ok(promText.includes("pulsequeue_jobs_enqueued_total 1"));
    } finally {
      server.close();
    }
  });
});
