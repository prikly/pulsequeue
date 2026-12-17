import { randomUUID } from "node:crypto";
import { Redis } from "ioredis";
import { computeRetryDelayMs, resolveRetryPolicy } from "./backoff.js";
import type { PulseEventBus } from "./events.js";
import type { EnqueueOptions, RetryPolicy, WorkerHeartbeat } from "./types.js";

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
  deduplicated?: boolean;
}

export interface DeadLetterJobRecord extends BrokerJobEnvelope {
  failedAt: string;
  lastError: string;
}

export interface BrokerQueueStats {
  queue: string;
  streamLength: number;
  delayedCount: number;
  dlqCount: number;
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
  eventBus?: PulseEventBus;
  idempotencyTtlSeconds?: number;
}

/**
 * Redis-backed distributed broker combining:
 * - Redis Streams with consumer groups for reliable at-least-once delivery
 * - Redis Sorted Sets (ZSET) + atomic Lua promotion for delayed & retry jobs
 * - Idempotency key deduplication via SET NX EX
 * - Dead-letter list, replay, queue stats & worker heartbeat keys
 */
export class RedisQueueBroker {
  private readonly redis: Redis;
  private readonly ownsClient: boolean;
  private readonly prefix: string;
  private readonly idempotencyTtlSeconds: number;
  readonly eventBus?: PulseEventBus;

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
    this.idempotencyTtlSeconds = options.idempotencyTtlSeconds ?? 3600;
    this.eventBus = options.eventBus;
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

  idempotencyKeyPath(queue: string, key: string): string {
    return `${this.prefix}:idem:${queue}:${key}`;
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
    const id = randomUUID();
    const envelope: BrokerJobEnvelope = {
      id,
      queue: options.queue,
      name: options.name,
      payload: options.payload,
      attempt: 1,
      retryPolicy,
      idempotencyKey: options.idempotencyKey ?? null,
      enqueuedAt: new Date().toISOString(),
    };

    if (options.idempotencyKey) {
      const redisKey = this.idempotencyKeyPath(options.queue, options.idempotencyKey);
      const claimed = await this.redis.set(
        redisKey,
        JSON.stringify(envelope),
        "EX",
        this.idempotencyTtlSeconds,
        "NX"
      );
      if (claimed !== "OK") {
        const existingRaw = await this.redis.get(redisKey);
        if (existingRaw) {
          const existing = JSON.parse(existingRaw) as BrokerJobEnvelope;
          return { ...existing, deduplicated: true };
        }
      }
    }

    if (options.delayMs && options.delayMs > 0) {
      const dueAt = Date.now() + options.delayMs;
      await this.redis.zadd(this.delayedKey(options.queue), dueAt, JSON.stringify(envelope));
    } else {
      await this.ensureGroup(options.queue);
      await this.redis.xadd(this.streamKey(options.queue), "*", "job", JSON.stringify(envelope));
    }

    this.eventBus?.publish({
      type: "job.enqueued",
      queue: envelope.queue,
      jobId: envelope.id,
      jobName: envelope.name,
      attempt: envelope.attempt,
      timestamp: new Date().toISOString(),
    });

    return envelope;
  }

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

    this.eventBus?.publish({
      type: "job.retried",
      queue: job.queue,
      jobId: job.id,
      jobName: job.name,
      attempt: nextEnvelope.attempt,
      timestamp: new Date().toISOString(),
      detail: errorMessage,
    });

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

    this.eventBus?.publish({
      type: "job.dead_letter",
      queue: job.queue,
      jobId: job.id,
      jobName: job.name,
      attempt: job.attempt,
      timestamp: new Date().toISOString(),
      detail: errorMessage,
    });
  }

  async getDeadLetterJobs(queue: string, limit: number = 50): Promise<DeadLetterJobRecord[]> {
    const items = await this.redis.lrange(this.dlqKey(queue), 0, limit - 1);
    return items.map((item) => JSON.parse(item) as DeadLetterJobRecord);
  }

  async replayDeadLetterJob(queue: string, jobId: string): Promise<BrokerJobEnvelope | null> {
    const dlqKey = this.dlqKey(queue);
    const rawItems = await this.redis.lrange(dlqKey, 0, -1);

    for (const raw of rawItems) {
      const parsed = JSON.parse(raw) as DeadLetterJobRecord;
      if (parsed.id === jobId) {
        const removed = await this.redis.lrem(dlqKey, 1, raw);
        if (removed === 0) return null;

        const replayed: BrokerJobEnvelope = {
          id: parsed.id,
          queue: parsed.queue,
          name: parsed.name,
          payload: parsed.payload,
          attempt: 1,
          retryPolicy: parsed.retryPolicy,
          idempotencyKey: parsed.idempotencyKey,
          enqueuedAt: new Date().toISOString(),
        };

        await this.ensureGroup(queue);
        await this.redis.xadd(this.streamKey(queue), "*", "job", JSON.stringify(replayed));
        this.eventBus?.publish({
          type: "dlq.replayed",
          queue,
          jobId: replayed.id,
          jobName: replayed.name,
          attempt: 1,
          timestamp: new Date().toISOString(),
        });
        return replayed;
      }
    }

    return null;
  }

  async getQueueStats(queue: string): Promise<BrokerQueueStats> {
    const [streamLength, delayedCount, dlqCount] = await Promise.all([
      this.redis.xlen(this.streamKey(queue)),
      this.redis.zcard(this.delayedKey(queue)),
      this.redis.llen(this.dlqKey(queue)),
    ]);
    return { queue, streamLength, delayedCount, dlqCount };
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

  async listActiveWorkers(): Promise<WorkerHeartbeat[]> {
    const keys = await this.redis.keys(`${this.prefix}:worker:*`);
    if (keys.length === 0) return [];
    const values = await this.redis.mget(...keys);
    return values
      .filter((v): v is string => typeof v === "string")
      .map((raw) => JSON.parse(raw) as WorkerHeartbeat);
  }

  async ping(): Promise<boolean> {
    return (await this.redis.ping()) === "PONG";
  }

  async close(): Promise<void> {
    if (this.ownsClient) {
      await this.redis.quit();
    }
  }
}
