import { randomUUID } from "node:crypto";
import { Redis } from "ioredis";
import { computeRetryDelayMs, resolveRetryPolicy } from "./backoff.js";
import type { EnqueueOptions, RetryPolicy } from "./types.js";

export interface BrokerJobEnvelope {
  id: string;
  streamEntryId?: string;
  queue: string;
  name: string;
  payload: Record<string, unknown>;
  attempt: number;
  retryPolicy: RetryPolicy;
  idempotencyKey: string | null;
  enqueuedAt: string;
}

const PROMOTE_DELAYED_LUA = `
local delayedKey = KEYS[1]
local streamKey = KEYS[2]
local nowMs = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])

local due = redis.call('ZRANGEBYSCORE', delayedKey, '-inf', nowMs, 'LIMIT', 0, limit)
if #due == 0 then
  return 0
end

for _, raw in ipairs(due) do
  redis.call('ZREM', delayedKey, raw)
  redis.call('XADD', streamKey, '*', 'job', raw)
end

return #due
`;

export interface RedisQueueBrokerOptions {
  redisUrl?: string;
  redis?: Redis;
  keyPrefix?: string;
}

/**
 * Redis-backed distributed broker combining:
 * - Redis Streams with consumer groups for reliable at-least-once delivery
 * - Redis Sorted Sets (ZSET) + atomic Lua promotion for delayed & retry jobs
 * - Dead-letter list & worker heartbeat keys
 */
export class RedisQueueBroker {
  private readonly redis: Redis;
  private readonly ownsClient: boolean;
  private readonly prefix: string;

  constructor(options: RedisQueueBrokerOptions = {}) {
    if (options.redis) {
      this.redis = options.redis;
      this.ownsClient = false;
    } else {
      this.redis = new Redis(options.redisUrl ?? process.env.REDIS_URL ?? "redis://127.0.0.1:6379", {
        maxRetriesPerRequest: 3,
      });
      this.ownsClient = true;
    }
    this.prefix = options.keyPrefix ?? "pq";
  }

  streamKey(queue: string): string {
    return `${this.prefix}:stream:${queue}`;
  }

  delayedKey(queue: string): string {
    return `${this.prefix}:delayed:${queue}`;
  }

  dlqKey(queue: string): string {
    return `${this.prefix}:dlq:${queue}`;
  }

  heartbeatKey(workerId: string): string {
    return `${this.prefix}:worker:${workerId}`;
  }

  groupName(queue: string): string {
    return `${this.prefix}-workers-${queue}`;
  }

  async ensureGroup(queue: string): Promise<void> {
    try {
      await this.redis.xgroup("CREATE", this.streamKey(queue), this.groupName(queue), "0", "MKSTREAM");
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      if (!msg.includes("BUSYGROUP")) {
        throw err;
      }
    }
  }

  async enqueue(options: EnqueueOptions): Promise<BrokerJobEnvelope> {
    const retryPolicy = resolveRetryPolicy(options.retryPolicy);
    const envelope: BrokerJobEnvelope = {
      id: randomUUID(),
      queue: options.queue,
      name: options.name,
      payload: options.payload,
      attempt: 1,
      retryPolicy,
      idempotencyKey: options.idempotencyKey ?? null,
      enqueuedAt: new Date().toISOString(),
    };

    if (options.delayMs && options.delayMs > 0) {
      const dueAt = Date.now() + options.delayMs;
      await this.redis.zadd(this.delayedKey(options.queue), dueAt, JSON.stringify(envelope));
      return envelope;
    }

    await this.ensureGroup(options.queue);
    await this.redis.xadd(this.streamKey(options.queue), "*", "job", JSON.stringify(envelope));
    return envelope;
  }

  /**
   * Atomically moves due delayed/retry jobs from the ZSET into the active Redis Stream.
   */
  async promoteDueDelayed(queue: string, batchSize: number = 50): Promise<number> {
    await this.ensureGroup(queue);
    const moved = await this.redis.eval(
      PROMOTE_DELAYED_LUA,
      2,
      this.delayedKey(queue),
      this.streamKey(queue),
      Date.now(),
      batchSize
    );
    return Number(moved);
  }

  /**
   * Claims up to `count` jobs for a specific worker consumer.
   */
  async claimJobs(
    queue: string,
    consumerId: string,
    count: number = 1,
    blockMs: number = 250
  ): Promise<BrokerJobEnvelope[]> {
    await this.ensureGroup(queue);
    const raw = (await this.redis.xreadgroup(
      "GROUP",
      this.groupName(queue),
      consumerId,
      "COUNT",
      count,
      "BLOCK",
      blockMs,
      "STREAMS",
      this.streamKey(queue),
      ">"
    )) as [string, [string, string[]][]][] | null;

    if (!raw || raw.length === 0) return [];

    const entries = raw[0]?.[1] ?? [];
    const jobs: BrokerJobEnvelope[] = [];
    for (const [entryId, fields] of entries) {
      const idx = fields.indexOf("job");
      if (idx === -1 || !fields[idx + 1]) continue;
      const parsed = JSON.parse(fields[idx + 1]) as BrokerJobEnvelope;
      parsed.streamEntryId = entryId;
      jobs.push(parsed);
    }
    return jobs;
  }

  async ackJob(queue: string, streamEntryId: string): Promise<void> {
    await this.redis.xack(this.streamKey(queue), this.groupName(queue), streamEntryId);
  }

  async scheduleRetry(job: BrokerJobEnvelope, errorMessage: string): Promise<number> {
    const delayMs = computeRetryDelayMs(job.attempt, job.retryPolicy);
    const nextEnvelope: BrokerJobEnvelope = {
      ...job,
      streamEntryId: undefined,
      attempt: job.attempt + 1,
    };

    if (job.streamEntryId) {
      await this.ackJob(job.queue, job.streamEntryId);
    }

    const dueAt = Date.now() + delayMs;
    await this.redis.zadd(
      this.delayedKey(job.queue),
      dueAt,
      JSON.stringify({ ...nextEnvelope, lastError: errorMessage })
    );
    return delayMs;
  }

  async moveToDeadLetter(job: BrokerJobEnvelope, errorMessage: string): Promise<void> {
    if (job.streamEntryId) {
      await this.ackJob(job.queue, job.streamEntryId);
    }
    await this.redis.lpush(
      this.dlqKey(job.queue),
      JSON.stringify({
        ...job,
        failedAt: new Date().toISOString(),
        lastError: errorMessage,
      })
    );
  }

  async getDeadLetterJobs(queue: string, limit: number = 50): Promise<Record<string, unknown>[]> {
    const items = await this.redis.lrange(this.dlqKey(queue), 0, limit - 1);
    return items.map((item) => JSON.parse(item) as Record<string, unknown>);
  }

  async recordHeartbeat(
    workerId: string,
    queues: string[],
    concurrency: number,
    activeJobs: number,
    ttlSeconds: number = 30
  ): Promise<void> {
    const payload = JSON.stringify({
      workerId,
      queues,
      concurrency,
      activeJobs,
      lastSeenAt: new Date().toISOString(),
    });
    await this.redis.set(this.heartbeatKey(workerId), payload, "EX", ttlSeconds);
  }

  async close(): Promise<void> {
    if (this.ownsClient) {
      await this.redis.quit();
    }
  }
}
