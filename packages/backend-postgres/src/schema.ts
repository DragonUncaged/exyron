// IF NOT EXISTS does not make concurrent CREATEs safe, so processes starting at the
// same moment take turns. The lock ends with the implicit transaction of this script.
export const SCHEMA_SQL = `
SELECT pg_advisory_xact_lock(hashtext('modulq_schema'));

CREATE TABLE IF NOT EXISTS modulq_jobs (
  id TEXT PRIMARY KEY,
  queue TEXT NOT NULL,
  name TEXT NOT NULL,
  payload JSONB NOT NULL DEFAULT '{}',
  status TEXT NOT NULL DEFAULT 'pending',
  priority INTEGER NOT NULL DEFAULT 0,
  tenant_id TEXT,
  idempotency_key TEXT,
  schema_version INTEGER,
  max_retries INTEGER NOT NULL DEFAULT 3,
  attempt INTEGER NOT NULL DEFAULT 1,
  backoff TEXT NOT NULL DEFAULT 'exponential',
  backoff_base INTEGER,
  backoff_cap INTEGER,
  backoff_jitter BOOLEAN,
  timeout INTEGER NOT NULL DEFAULT 30000,
  workflow_id TEXT,
  step_id TEXT,
  parent_job_id TEXT,
  trace_id TEXT,
  span_id TEXT,
  run_at TIMESTAMPTZ,
  cron TEXT,
  deadline TIMESTAMPTZ,
  result JSONB,
  error JSONB,
  meta JSONB NOT NULL DEFAULT '{}',
  completion_token TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  started_at TIMESTAMPTZ,
  completed_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_modulq_jobs_dequeue
  ON modulq_jobs (queue, status, priority DESC, created_at ASC);

CREATE INDEX IF NOT EXISTS idx_modulq_jobs_scheduled
  ON modulq_jobs (run_at)
  WHERE status = 'scheduled';

CREATE INDEX IF NOT EXISTS idx_modulq_jobs_tenant
  ON modulq_jobs (tenant_id, queue, status);

CREATE INDEX IF NOT EXISTS idx_modulq_jobs_idempotency
  ON modulq_jobs (idempotency_key)
  WHERE idempotency_key IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_modulq_jobs_workflow
  ON modulq_jobs (workflow_id)
  WHERE workflow_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_modulq_jobs_status
  ON modulq_jobs (status);

CREATE TABLE IF NOT EXISTS modulq_locks (
  key TEXT PRIMARY KEY,
  expires_at TIMESTAMPTZ NOT NULL,
  acquired_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS modulq_paused_queues (
  queue TEXT PRIMARY KEY,
  paused_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
`
