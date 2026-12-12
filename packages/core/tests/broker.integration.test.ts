import { after, describe, it } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { Redis } from "ioredis";
import { RedisQueueBroker } from "../src/broker.js";
import { PulseWorker } from "../src/worker.js";

const REDIS_URL = process.env.REDIS_URL ?? "redis://127.0.0.1:6379";

describe("PulseQueue Redis broker & worker runtime", () => {
  const prefix = `pqtest-${randomUUID().slice(0, 8)}`;
  const redis = new Redis(REDIS_URL);
  const broker = new RedisQueueBroker({ redis, keyPrefix: prefix });

  after(async () => {
    const keys = await redis.keys(`${prefix}:*`);
    if (keys.length > 0) {
      await redis.del(...keys);
    }
    await redis.quit();
  });

  it("processes jobs, retries failures with backoff, and promotes exhausted jobs to DLQ", async () => {
    const queue = "emails";
    const delivered: string[] = [];
    let flakyAttempts = 0;

    const worker = new PulseWorker({
      queue,
      broker,
      concurrency: 2,
      pollIntervalMs: 25,
    });

    worker
      .register("welcome", async (job) => {
        delivered.push(String(job.payload.to));
      })
      .register("flaky", async () => {
        flakyAttempts += 1;
        if (flakyAttempts < 2) {
          throw new Error("transient smtp timeout");
        }
      })
      .register("always_fails", async () => {
        throw new Error("permanent validation error");
      });

    worker.start();

    await broker.enqueue({
      queue,
      name: "welcome",
      payload: { to: "abhi@example.com" },
    });

    await broker.enqueue({
      queue,
      name: "flaky",
      payload: { seq: 1 },
      retryPolicy: { maxAttempts: 3, baseDelayMs: 20, maxDelayMs: 40, strategy: "fixed" },
    });

    await broker.enqueue({
      queue,
      name: "always_fails",
      payload: { seq: 2 },
      retryPolicy: { maxAttempts: 2, baseDelayMs: 15, maxDelayMs: 30, strategy: "fixed" },
    });

    const deadline = Date.now() + 4000;
    while (Date.now() < deadline) {
      const dlq = await broker.getDeadLetterJobs(queue);
      if (delivered.length === 1 && flakyAttempts === 2 && dlq.length === 1) {
        break;
      }
      await new Promise((r) => setTimeout(r, 40));
    }

    await worker.stop();

    assert.deepEqual(delivered, ["abhi@example.com"]);
    assert.equal(flakyAttempts, 2);

    const dlq = await broker.getDeadLetterJobs(queue);
    assert.equal(dlq.length, 1);
    assert.equal(dlq[0].name, "always_fails");
    assert.equal(dlq[0].lastError, "permanent validation error");
  });

  it("respects worker concurrency limits", async () => {
    const queue = "resize";
    let active = 0;
    let peakActive = 0;
    let completed = 0;

    const worker = new PulseWorker({
      queue,
      broker,
      concurrency: 2,
      pollIntervalMs: 20,
    });

    worker.register("thumb", async () => {
      active += 1;
      peakActive = Math.max(peakActive, active);
      await new Promise((r) => setTimeout(r, 60));
      active -= 1;
      completed += 1;
    });

    worker.start();
    await Promise.all(
      [1, 2, 3, 4].map((i) => broker.enqueue({ queue, name: "thumb", payload: { i } }))
    );

    const deadline = Date.now() + 4000;
    while (Date.now() < deadline && completed < 4) {
      await new Promise((r) => setTimeout(r, 30));
    }
    await worker.stop();

    assert.equal(completed, 4);
    assert.ok(peakActive <= 2, `Expected peak concurrency <= 2, got ${peakActive}`);
  });
});
