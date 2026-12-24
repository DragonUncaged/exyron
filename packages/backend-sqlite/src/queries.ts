import type { JobFilter } from '@exyron/core'

export const INSERT_JOB = `
INSERT INTO jobs (
  id, queue, name, payload, status, priority,
  tenant_id, idempotency_key, schema_version,
  max_retries, attempt, backoff, backoff_base, backoff_cap, backoff_jitter,
  timeout, workflow_id, step_id, parent_job_id,
  trace_id, span_id, run_at, cron, deadline,
  result, error, meta, completion_token,
  created_at, started_at, completed_at
) VALUES (
  @id, @queue, @name, @payload, @status, @priority,
  @tenant_id, @idempotency_key, @schema_version,
  @max_retries, @attempt, @backoff, @backoff_base, @backoff_cap, @backoff_jitter,
  @timeout, @workflow_id, @step_id, @parent_job_id,
  @trace_id, @span_id, @run_at, @cron, @deadline,
  @result, @error, @meta, @completion_token,
  @created_at, @started_at, @completed_at
)
`

export const SELECT_JOB_BY_ID = `SELECT * FROM jobs WHERE id = ?`

export const SELECT_FOR_DEQUEUE = `
SELECT id FROM jobs
WHERE queue = ? AND status = 'pending' AND (run_at IS NULL OR run_at <= ?)
ORDER BY priority DESC, created_at ASC
LIMIT ?
`

export const UPDATE_DEQUEUE = `
UPDATE jobs
SET status = 'active', started_at = ?, completion_token = ?
WHERE id = ?
`

export const ACK_WITH_TOKEN = `
UPDATE jobs SET status = 'completed', completed_at = ?, result = COALESCE(?, result)
WHERE id = ? AND completion_token = ?
`

export const ACK_WITHOUT_TOKEN = `
UPDATE jobs SET status = 'completed', completed_at = ?, result = COALESCE(?, result)
WHERE id = ?
`

// With a token, only the claim held under it; without one, the job in any state
const NACKED = `id = @id AND (@token IS NULL OR (status = 'active' AND completion_token = @token))
  AND (@from_statuses IS NULL OR status IN (SELECT value FROM json_each(@from_statuses)))`

export const NACK_DEAD = `
UPDATE jobs SET status = 'dead', error = @error
WHERE ${NACKED}
`

export const NACK_FAILED = `
UPDATE jobs SET status = 'failed', error = @error
WHERE ${NACKED}
`

export const NACK_REQUEUE = `
UPDATE jobs SET status = 'pending', run_at = @run_at, attempt = attempt + 1, error = COALESCE(@error, error)
WHERE ${NACKED}
`

export const POLL_SCHEDULED = `
SELECT id FROM jobs
WHERE status = 'scheduled' AND run_at <= ?
ORDER BY run_at ASC
LIMIT ?
`

export const UPDATE_SCHEDULED_TO_PENDING = `
UPDATE jobs SET status = 'pending'
WHERE id = ?
`

export const ACQUIRE_LOCK = `INSERT OR IGNORE INTO locks (key, expires_at, token) VALUES (?, ?, ?)`

export const DELETE_EXPIRED_LOCK = `DELETE FROM locks WHERE key = ? AND expires_at <= ?`

export const RELEASE_LOCK = `DELETE FROM locks WHERE key = ? AND token = ?`

// Only while this worker still holds the job, i.e. the completion token matches
export const RETURN_JOB = `
UPDATE jobs
SET status = 'pending', started_at = NULL, completion_token = NULL, attempt = attempt + ?
WHERE id = ? AND status = 'active' AND completion_token = ?
`

export const PAUSE_QUEUE = `INSERT OR IGNORE INTO paused_queues (queue, paused_at) VALUES (?, ?)`

export const RESUME_QUEUE = `DELETE FROM paused_queues WHERE queue = ?`

export const SELECT_PAUSED = `SELECT 1 FROM paused_queues WHERE queue = ?`

// One index seek for each queue, instead of a pass over every row
export const LIST_QUEUES = `
WITH RECURSIVE known (queue) AS (
  SELECT MIN(queue) FROM jobs
  UNION ALL
  SELECT (SELECT MIN(queue) FROM jobs WHERE queue > known.queue) FROM known WHERE known.queue IS NOT NULL
)
SELECT queue FROM known WHERE queue IS NOT NULL
`

// Answered from idx_jobs_dequeue alone, which starts with (queue, status)
export const COUNT_BY_STATUS = `SELECT status, COUNT(*) AS total FROM jobs WHERE queue = ? GROUP BY status`

export interface ListJobsQuery {
  sql: string
  params: unknown[]
}

export function buildListJobsQuery(filter: JobFilter): ListJobsQuery {
  const conditions: string[] = []
  const params: unknown[] = []

  if (filter.queue) {
    conditions.push('queue = ?')
    params.push(filter.queue)
  }

  if (filter.status) {
    if (Array.isArray(filter.status)) {
      const placeholders = filter.status.map(() => '?').join(', ')
      conditions.push(`status IN (${placeholders})`)
      params.push(...filter.status)
    } else {
      conditions.push('status = ?')
      params.push(filter.status)
    }
  }

  if (filter.tenantId) {
    conditions.push('tenant_id = ?')
    params.push(filter.tenantId)
  }

  if (filter.name) {
    conditions.push('name = ?')
    params.push(filter.name)
  }

  if (filter.from) {
    conditions.push('created_at >= ?')
    params.push(filter.from.toISOString())
  }

  if (filter.to) {
    conditions.push('created_at <= ?')
    params.push(filter.to.toISOString())
  }

  const whereClause = conditions.length > 0
    ? `WHERE ${conditions.join(' AND ')}`
    : ''

  const sortColumn = filter.sortBy === 'priority' ? 'priority'
    : filter.sortBy === 'runAt' ? 'run_at'
    : 'created_at'
  const sortOrder = filter.sortOrder === 'asc' ? 'ASC' : 'DESC'

  const limit = filter.limit ?? 50
  const offset = filter.offset ?? 0

  const sql = `
    WITH page AS (
      SELECT * FROM jobs ${whereClause}
      ORDER BY ${sortColumn} ${sortOrder}, id ${sortOrder} LIMIT ? OFFSET ?
    ),
    totals AS (SELECT COUNT(*) AS total FROM jobs ${whereClause})
    SELECT page.*, totals.total FROM totals LEFT JOIN page ON TRUE
    ORDER BY page.${sortColumn} ${sortOrder}, page.id ${sortOrder}
  `
  return { sql, params: [...params, limit === Infinity ? -1 : limit, offset, ...params] }
}
