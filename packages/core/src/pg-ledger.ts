import type { Pool } from "pg";
import type { BrokerJobEnvelope } from "./broker.js";
import type { JobStatus } from "./types.js";

export interface StoredAttempt {
  id: number;
  jobId: string;
  attemptNumber: number;
  workerId: string;
  startedAt: Date;
  finishedAt: Date | null;
  durationMs: number | null;
  errorMessage: string | null;
}

/**
 * Persistent PostgreSQL job ledger storing job metadata and per-attempt execution traces.
 */
export class PostgresJobLedger {
  constructor(private readonly pool: Pool) {}

  async recordEnqueued(job: BrokerJobEnvelope): Promise<void> {
    await this.pool.query(
      `INSERT INTO jobs
         (id, queue_name, job_name, payload, status, attempt, max_attempts, base_delay_ms, max_delay_ms, idempotency_key)
       VALUES ($1, $2, $3, $4::jsonb, 'pending', $5, $6, $7, $8, $9)
       ON CONFLICT (id) DO NOTHING`,
      [
        job.id,
        job.queue,
        job.name,
        JSON.stringify(job.payload),
        job.attempt,
        job.retryPolicy.maxAttempts,
        job.retryPolicy.baseDelayMs,
        job.retryPolicy.maxDelayMs,
        job.idempotencyKey,
      ]
    );
  }

  async updateStatus(jobId: string, status: JobStatus, attempt: number, lastError?: string): Promise<void> {
    await this.pool.query(
      `UPDATE jobs
       SET status = $2::job_status,
           attempt = $3,
           last_error = COALESCE($4, last_error),
           updated_at = NOW()
       WHERE id = $1`,
      [jobId, status, attempt, lastError ?? null]
    );
  }

  async recordAttempt(input: {
    jobId: string;
    attemptNumber: number;
    workerId: string;
    durationMs: number;
    errorMessage?: string | null;
  }): Promise<void> {
    await this.pool.query(
      `INSERT INTO job_attempts (job_id, attempt_number, worker_id, finished_at, duration_ms, error_message)
       VALUES ($1, $2, $3, NOW(), $4, $5)`,
      [input.jobId, input.attemptNumber, input.workerId, input.durationMs, input.errorMessage ?? null]
    );
  }

  async getJobAttempts(jobId: string): Promise<StoredAttempt[]> {
    const res = await this.pool.query<{
      id: string;
      job_id: string;
      attempt_number: number;
      worker_id: string;
      started_at: Date;
      finished_at: Date | null;
      duration_ms: number | null;
      error_message: string | null;
    }>(
      `SELECT id, job_id, attempt_number, worker_id, started_at, finished_at, duration_ms, error_message
       FROM job_attempts
       WHERE job_id = $1
       ORDER BY attempt_number ASC`,
      [jobId]
    );

    return res.rows.map((r) => ({
      id: Number(r.id),
      jobId: r.job_id,
      attemptNumber: Number(r.attempt_number),
      workerId: r.worker_id,
      startedAt: new Date(r.started_at),
      finishedAt: r.finished_at ? new Date(r.finished_at) : null,
      durationMs: r.duration_ms !== null ? Number(r.duration_ms) : null,
      errorMessage: r.error_message,
    }));
  }
}
