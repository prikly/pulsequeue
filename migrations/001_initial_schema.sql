-- PulseQueue Initial PostgreSQL Schema
-- Tracks persistent job records, execution attempt history, and worker heartbeats.

CREATE TYPE job_status AS ENUM (
  'pending',
  'delayed',
  'active',
  'completed',
  'failed',
  'dead_letter'
);

CREATE TABLE IF NOT EXISTS jobs (
  id UUID PRIMARY KEY,
  queue_name VARCHAR(128) NOT NULL,
  job_name VARCHAR(128) NOT NULL,
  payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  status job_status NOT NULL DEFAULT 'pending',
  priority SMALLINT NOT NULL DEFAULT 0,
  attempt INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 5,
  base_delay_ms INTEGER NOT NULL DEFAULT 500,
  max_delay_ms INTEGER NOT NULL DEFAULT 60000,
  idempotency_key VARCHAR(256),
  last_error TEXT,
  available_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  CONSTRAINT jobs_unique_idempotency UNIQUE (queue_name, idempotency_key)
);

CREATE INDEX IF NOT EXISTS idx_jobs_dispatch
  ON jobs (queue_name, status, priority DESC, available_at ASC)
  WHERE status IN ('pending', 'delayed');

CREATE INDEX IF NOT EXISTS idx_jobs_dlq
  ON jobs (queue_name, updated_at DESC)
  WHERE status = 'dead_letter';

CREATE TABLE IF NOT EXISTS job_attempts (
  id BIGSERIAL PRIMARY KEY,
  job_id UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  attempt_number INTEGER NOT NULL,
  worker_id VARCHAR(128) NOT NULL,
  started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  finished_at TIMESTAMPTZ,
  duration_ms INTEGER,
  error_message TEXT,
  stack_trace TEXT
);

CREATE INDEX IF NOT EXISTS idx_job_attempts_job_id
  ON job_attempts (job_id, attempt_number DESC);

CREATE TABLE IF NOT EXISTS worker_heartbeats (
  worker_id VARCHAR(128) PRIMARY KEY,
  queues TEXT[] NOT NULL,
  concurrency INTEGER NOT NULL,
  active_jobs INTEGER NOT NULL DEFAULT 0,
  last_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
