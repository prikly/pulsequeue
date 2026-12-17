import { after, describe, it } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { Redis } from "ioredis";
import { RedisQueueBroker } from "../src/broker.js";
import { CronScheduler, matchesCron } from "../src/cron.js";

const REDIS_URL = process.env.REDIS_URL ?? "redis://127.0.0.1:6379";

describe("PulseQueue CronScheduler & idempotency", () => {
  const prefix = `pqcron-${randomUUID().slice(0, 8)}`;
  const redis = new Redis(REDIS_URL);
  const broker = new RedisQueueBroker({ redis, keyPrefix: prefix });

  after(async () => {
    const keys = await redis.keys(`${prefix}:*`);
    if (keys.length > 0) await redis.del(...keys);
    await redis.quit();
  });

  it("evaluates 5-field cron expressions accurately", () => {
    const sample = new Date("2026-12-17T09:15:00.000Z"); // Thursday (4)
    assert.equal(matchesCron("*/5 9 * 12 4", sample), true);
    assert.equal(matchesCron("0 9 * * *", sample), false);
    assert.throws(() => matchesCron("invalid cron", sample));
  });

  it("deduplicates repeated idempotent enqueues and cron ticks", async () => {
    const first = await broker.enqueue({
      queue: "cron-q",
      name: "sync",
      payload: { ok: true },
      idempotencyKey: "req-123",
    });
    const dup = await broker.enqueue({
      queue: "cron-q",
      name: "sync",
      payload: { ok: true },
      idempotencyKey: "req-123",
    });

    assert.equal(first.deduplicated, undefined);
    assert.equal(dup.deduplicated, true);
    assert.equal(dup.id, first.id);

    const schedulerA = new CronScheduler(broker);
    const schedulerB = new CronScheduler(broker);
    const def = {
      id: "daily-cleanup",
      cron: "15 9 * * *",
      queue: "cron-q",
      jobName: "cleanup",
      payload: {},
    };
    schedulerA.register(def);
    schedulerB.register(def);

    const tickTime = new Date("2026-12-17T09:15:00.000Z");
    const firedA = await schedulerA.tick(tickTime);
    const firedB = await schedulerB.tick(tickTime);

    assert.equal(firedA.length, 1);
    assert.equal(firedB.length, 0);
  });
});
