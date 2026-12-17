import { randomUUID } from "node:crypto";
import { Redis } from "ioredis";
import { RedisQueueBroker } from "../packages/core/src/broker.js";
import { PulseWorker } from "../packages/core/src/worker.js";

const JOB_COUNT = Number(process.env.BENCH_JOBS ?? 500);
const REDIS_URL = process.env.REDIS_URL ?? "redis://127.0.0.1:6379";

async function main() {
  const prefix = `pqbench-${randomUUID().slice(0, 8)}`;
  const redis = new Redis(REDIS_URL);
  const broker = new RedisQueueBroker({ redis, keyPrefix: prefix });
  const queue = "bench";

  let processed = 0;
  const worker = new PulseWorker({ queue, broker, concurrency: 16, pollIntervalMs: 5 });
  worker.register("noop", async () => {
    processed += 1;
  });

  const t0 = performance.now();
  await Promise.all(
    Array.from({ length: JOB_COUNT }, (_, idx) =>
      broker.enqueue({ queue, name: "noop", payload: { idx } })
    )
  );
  const enqueueMs = performance.now() - t0;

  const t1 = performance.now();
  worker.start();
  while (processed < JOB_COUNT) {
    await new Promise((r) => setTimeout(r, 10));
  }
  const drainMs = performance.now() - t1;
  await worker.stop();

  const keys = await redis.keys(`${prefix}:*`);
  if (keys.length > 0) await redis.del(...keys);
  await redis.quit();

  const enqueueRate = Math.round((JOB_COUNT / enqueueMs) * 1000);
  const drainRate = Math.round((JOB_COUNT / drainMs) * 1000);
  console.log(
    JSON.stringify({
      jobs: JOB_COUNT,
      enqueueMs: Math.round(enqueueMs),
      enqueueJobsPerSec: enqueueRate,
      drainMs: Math.round(drainMs),
      drainJobsPerSec: drainRate,
    })
  );
}

void main();
