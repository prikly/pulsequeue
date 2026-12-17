import type { BrokerJobEnvelope, RedisQueueBroker } from "./broker.js";

export interface CronSchedule {
  id: string;
  cron: string;
  queue: string;
  jobName: string;
  payload: Record<string, unknown>;
}

function matchField(expr: string, value: number, min: number, max: number): boolean {
  if (expr === "*") return true;

  for (const part of expr.split(",")) {
    const [rangePart, stepPart] = part.split("/");
    const step = stepPart ? Number(stepPart) : 1;
    if (!Number.isInteger(step) || step <= 0) {
      throw new Error(`Invalid cron step "${part}"`);
    }

    let start = min;
    let end = max;

    if (rangePart !== "*") {
      if (rangePart.includes("-")) {
        const [a, b] = rangePart.split("-").map(Number);
        if (!Number.isInteger(a) || !Number.isInteger(b) || a < min || b > max || a > b) {
          throw new Error(`Invalid cron range "${part}"`);
        }
        start = a;
        end = b;
      } else {
        const exact = Number(rangePart);
        if (!Number.isInteger(exact) || exact < min || exact > max) {
          throw new Error(`Invalid cron value "${part}"`);
        }
        start = exact;
        end = stepPart ? max : exact;
      }
    }

    if (value >= start && value <= end && (value - start) % step === 0) {
      return true;
    }
  }

  return false;
}

/**
 * Evaluates a standard 5-field UTC cron expression (`min hour dom month dow`) against a Date.
 */
export function matchesCron(cronExpr: string, date: Date = new Date()): boolean {
  const fields = cronExpr.trim().split(/\s+/);
  if (fields.length !== 5) {
    throw new Error(`Expected 5-field cron expression, got "${cronExpr}"`);
  }

  const [minExpr, hourExpr, domExpr, monthExpr, dowExpr] = fields;
  return (
    matchField(minExpr, date.getUTCMinutes(), 0, 59) &&
    matchField(hourExpr, date.getUTCHours(), 0, 23) &&
    matchField(domExpr, date.getUTCDate(), 1, 31) &&
    matchField(monthExpr, date.getUTCMonth() + 1, 1, 12) &&
    matchField(dowExpr, date.getUTCDay(), 0, 6)
  );
}

/**
 * Minute-bucketed cron scheduler using broker idempotency keys so multiple scheduler
 * instances never double-enqueue the same scheduled tick.
 */
export class CronScheduler {
  private readonly schedules: CronSchedule[] = [];
  private timer: NodeJS.Timeout | null = null;

  constructor(private readonly broker: RedisQueueBroker) {}

  register(schedule: CronSchedule): this {
    matchesCron(schedule.cron, new Date());
    this.schedules.push(schedule);
    return this;
  }

  async tick(now: Date = new Date()): Promise<BrokerJobEnvelope[]> {
    const minuteBucket = now.toISOString().slice(0, 16); // YYYY-MM-DDTHH:MM
    const dispatched: BrokerJobEnvelope[] = [];

    for (const sched of this.schedules) {
      if (!matchesCron(sched.cron, now)) continue;
      const env = await this.broker.enqueue({
        queue: sched.queue,
        name: sched.jobName,
        payload: sched.payload,
        idempotencyKey: `cron:${sched.id}:${minuteBucket}`,
      });
      if (!env.deduplicated) {
        dispatched.push(env);
      }
    }

    return dispatched;
  }

  start(intervalMs: number = 15_000): void {
    if (this.timer) return;
    this.timer = setInterval(() => {
      void this.tick();
    }, intervalMs);
    this.timer.unref();
  }

  stop(): void {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }
  }
}
