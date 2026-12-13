import { after, describe, it } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { Redis } from "ioredis";
import { RedisQueueBroker } from "../src/broker.js";
import { PulseEventBus } from "../src/events.js";
import { createControlPlaneHandler } from "../src/server.js";
import { PulseWorker } from "../src/worker.js";

const REDIS_URL = process.env.REDIS_URL ?? "redis://127.0.0.1:6379";

describe("PulseQueue HTTP Control Plane & SSE", () => {
  const prefix = `pqhttp-${randomUUID().slice(0, 8)}`;
  const redis = new Redis(REDIS_URL);
  const eventBus = new PulseEventBus();
  const broker = new RedisQueueBroker({ redis, keyPrefix: prefix, eventBus });

  after(async () => {
    const keys = await redis.keys(`${prefix}:*`);
    if (keys.length > 0) {
      await redis.del(...keys);
    }
    await redis.quit();
  });

  it("enqueues jobs, exposes queue/worker stats, replays DLQ jobs, and streams SSE events", async () => {
    const server = createServer(createControlPlaneHandler({ broker, eventBus }));
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const port = (server.address() as AddressInfo).port;
    const baseUrl = `http://127.0.0.1:${port}`;

    let shouldFail = true;
    const processed: string[] = [];
    const worker = new PulseWorker({
      queue: "invoices",
      broker,
      concurrency: 1,
      pollIntervalMs: 25,
    });
    worker.register("generate", async (job) => {
      if (shouldFail) throw new Error("pdf renderer crashed");
      processed.push(String(job.payload.invoiceId));
    });

    const sseController = new AbortController();
    const sseChunks: string[] = [];

    try {
      // Connect SSE stream
      const sseRes = await fetch(`${baseUrl}/api/v1/events/stream`, {
        signal: sseController.signal,
      });
      assert.equal(sseRes.status, 200);
      const reader = sseRes.body?.getReader();
      assert.ok(reader);
      const readLoop = (async () => {
        const decoder = new TextDecoder();
        try {
          while (true) {
            const { value, done } = await reader.read();
            if (done) break;
            sseChunks.push(decoder.decode(value, { stream: true }));
          }
        } catch {
          // Expected when aborted at test teardown
        }
      })();

      // Health check
      const healthRes = await fetch(`${baseUrl}/health`);
      assert.equal(healthRes.status, 200);
      assert.deepEqual(await healthRes.json(), { status: "ok", redis: "ok" });

      // Invalid payload -> 400
      const badRes = await fetch(`${baseUrl}/api/v1/jobs`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ queue: "invoices" }),
      });
      assert.equal(badRes.status, 400);

      // Enqueue job that fails once and lands in DLQ
      worker.start();
      const createRes = await fetch(`${baseUrl}/api/v1/jobs`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          queue: "invoices",
          name: "generate",
          payload: { invoiceId: "INV-42" },
          retryPolicy: { maxAttempts: 1, baseDelayMs: 10, maxDelayMs: 10, strategy: "fixed" },
        }),
      });
      assert.equal(createRes.status, 201);
      const created = (await createRes.json()) as { job: { id: string } };

      // Wait until job enters DLQ
      const dlqDeadline = Date.now() + 4000;
      let dlqCount = 0;
      while (Date.now() < dlqDeadline) {
        const dlqRes = await fetch(`${baseUrl}/api/v1/queues/invoices/dlq`);
        const dlqBody = (await dlqRes.json()) as { count: number };
        if (dlqBody.count === 1) {
          dlqCount = 1;
          break;
        }
        await new Promise((r) => setTimeout(r, 35));
      }
      assert.equal(dlqCount, 1);

      // Verify workers and stats endpoints
      const workersRes = await fetch(`${baseUrl}/api/v1/workers`);
      const workersBody = (await workersRes.json()) as { count: number };
      assert.ok(workersBody.count >= 1);

      const statsRes = await fetch(`${baseUrl}/api/v1/queues/invoices/stats`);
      const statsBody = (await statsRes.json()) as { dlqCount: number };
      assert.equal(statsBody.dlqCount, 1);

      // Fix handler and replay from DLQ via REST API
      shouldFail = false;
      const replayRes = await fetch(
        `${baseUrl}/api/v1/queues/invoices/dlq/${created.job.id}/replay`,
        { method: "POST" }
      );
      assert.equal(replayRes.status, 200);

      const doneDeadline = Date.now() + 4000;
      while (Date.now() < doneDeadline && processed.length === 0) {
        await new Promise((r) => setTimeout(r, 35));
      }
      assert.deepEqual(processed, ["INV-42"]);

      const allSse = sseChunks.join("");
      assert.ok(allSse.includes("job.enqueued"));
      assert.ok(allSse.includes("job.dead_letter"));
      assert.ok(allSse.includes("dlq.replayed"));
      assert.ok(allSse.includes("job.completed"));

      sseController.abort();
      await readLoop;
    } finally {
      await worker.stop();
      server.close();
    }
  });
});
