export type JobStatus =
  | "pending"
  | "delayed"
  | "active"
  | "completed"
  | "failed"
  | "dead_letter";

export type BackoffStrategy = "exponential_full_jitter" | "fixed";

export interface RetryPolicy {
  maxAttempts: number;
  baseDelayMs: number;
  maxDelayMs: number;
  strategy: BackoffStrategy;
}

export interface EnqueueOptions {
  queue: string;
  name: string;
  payload: Record<string, unknown>;
  priority?: number;
  idempotencyKey?: string;
  delayMs?: number;
  retryPolicy?: Partial<RetryPolicy>;
}

export interface JobRecord {
  id: string;
  queue: string;
  name: string;
  payload: Record<string, unknown>;
  status: JobStatus;
  priority: number;
  attempt: number;
  retryPolicy: RetryPolicy;
  idempotencyKey: string | null;
  availableAt: Date;
  createdAt: Date;
  updatedAt: Date;
  lastError?: string;
}

export interface WorkerHeartbeat {
  workerId: string;
  queues: string[];
  concurrency: number;
  activeJobs: number;
  lastSeenAt: Date;
}

export interface QueueMetrics {
  queue: string;
  pending: number;
  delayed: number;
  active: number;
  completed: number;
  deadLetter: number;
}
