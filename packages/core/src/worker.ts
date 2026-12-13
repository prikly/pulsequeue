import { randomUUID } from "node:crypto";
import { canRetryJob } from "./backoff.js";
import type { BrokerJobEnvelope, RedisQueueBroker } from "./broker.js";

export type JobHandler = (job: BrokerJobEnvelope) => Promise<void>;

export interface PulseWorkerOptions {
  queue: string;
  broker: RedisQueueBroker;
  concurrency?: number;
  pollIntervalMs?: number;
  heartbeatIntervalMs?: number;
  workerId?: string;
}

/**
 * Concurrency-bounded worker runtime that polls delayed ZSET promotions,
 * executes registered job handlers, emits heartbeats, and drains gracefully on stop().
 */
export class PulseWorker {
  readonly workerId: string;
  private readonly queue: string;
  private readonly broker: RedisQueueBroker;
  private readonly concurrency: number;
  private readonly pollIntervalMs: number;
  private readonly heartbeatIntervalMs: number;
  private readonly handlers = new Map<string, JobHandler>();
  private readonly inFlight = new Set<Promise<void>>();
  private running = false;
  private heartbeatTimer: NodeJS.Timeout | null = null;
  private loopPromise: Promise<void> | null = null;

  constructor(options: PulseWorkerOptions) {
    this.workerId = options.workerId ?? `worker-${randomUUID().slice(0, 8)}`;
    this.queue = options.queue;
    this.broker = options.broker;
    this.concurrency = Math.max(1, options.concurrency ?? 4);
    this.pollIntervalMs = options.pollIntervalMs ?? 50;
    this.heartbeatIntervalMs = options.heartbeatIntervalMs ?? 5000;
  }

  register(jobName: string, handler: JobHandler): this {
    this.handlers.set(jobName, handler);
    return this;
  }

  start(): void {
    if (this.running) return;
    this.running = true;

    void this.broker.recordHeartbeat(this.workerId, [this.queue], this.concurrency, 0);
    this.heartbeatTimer = setInterval(() => {
      void this.broker.recordHeartbeat(
        this.workerId,
        [this.queue],
        this.concurrency,
        this.inFlight.size
      );
    }, this.heartbeatIntervalMs);
    this.heartbeatTimer.unref();

    this.loopPromise = this.pollLoop();
  }

  async stop(): Promise<void> {
    this.running = false;
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    if (this.loopPromise) {
      await this.loopPromise;
      this.loopPromise = null;
    }
    await Promise.allSettled(this.inFlight);
  }

  private async pollLoop(): Promise<void> {
    while (this.running) {
      try {
        await this.broker.promoteDueDelayed(this.queue);
        const availableSlots = this.concurrency - this.inFlight.size;

        if (availableSlots <= 0) {
          await new Promise((r) => setTimeout(r, this.pollIntervalMs));
          continue;
        }

        const jobs = await this.broker.claimJobs(
          this.queue,
          this.workerId,
          availableSlots,
          this.pollIntervalMs
        );

        for (const job of jobs) {
          const task = this.executeJob(job).finally(() => {
            this.inFlight.delete(task);
          });
          this.inFlight.add(task);
        }
      } catch {
        if (this.running) {
          await new Promise((r) => setTimeout(r, this.pollIntervalMs));
        }
      }
    }
  }

  private async executeJob(job: BrokerJobEnvelope): Promise<void> {
    const handler = this.handlers.get(job.name);
    if (!handler) {
      await this.broker.moveToDeadLetter(job, `No handler registered for job "${job.name}"`);
      return;
    }

    try {
      await handler(job);
      if (job.streamEntryId) {
        await this.broker.ackJob(this.queue, job.streamEntryId);
      }
      this.broker.eventBus?.publish({
        type: "job.completed",
        queue: job.queue,
        jobId: job.id,
        jobName: job.name,
        attempt: job.attempt,
        timestamp: new Date().toISOString(),
      });
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      if (canRetryJob(job.attempt, job.retryPolicy)) {
        await this.broker.scheduleRetry(job, msg);
      } else {
        await this.broker.moveToDeadLetter(job, msg);
      }
    }
  }
}
